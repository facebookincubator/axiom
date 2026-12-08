# Copyright (c) Meta Platforms, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# Calls the test table functions, which the Collagen test server registers (see
# axiom/logical_plan/tests/TestTableFunctions.h). Local Spark runs a reference
# implementation of each one, built from DataFrame operations.

import uuid
from typing import Any, Callable

from axiom.pyspark.table_function import table_function
from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession
from pyspark.sql.connect.session import SparkSession as ConnectSparkSession

CATALOG = "local-hive"


def _above_then_all(
    spark: SparkSession, table: DataFrame, threshold: int = 0
) -> DataFrame:
    rows = table.select("k")
    return rows.filter(F.col("k") > threshold).union(rows)


def _row_sum(spark: SparkSession, table: DataFrame) -> DataFrame:
    first, second = table.columns
    return table.select((F.col(first) + F.col(second)).alias("total"))


def _repeat(
    spark: SparkSession, table: DataFrame, count: int | None = None
) -> DataFrame:
    repeated = (
        F.expr("array_repeat(k, count)")
        if count is None
        else F.array_repeat("k", count)
    )
    return table.select(repeated.alias("k"))


def _sequence(spark: SparkSession, *args: Any, **kwargs: Any) -> DataFrame:
    def numbers(start: int, stop: int, step: int = 1) -> DataFrame:
        return spark.range(start, stop + 1, step).select(
            F.col("id").alias("sequential_number")
        )

    if len(args) + len(kwargs) == 1:
        return numbers(1, *args, **kwargs)
    return numbers(*args, **kwargs)


def _reachable(spark: SparkSession, edges: DataFrame, source: int) -> DataFrame:
    successors: dict[int, list[int]] = {}
    for row in edges.collect():
        successors.setdefault(row.src, []).append(row.dst)
    reached = {source}
    pending = [source]
    while pending:
        for vertex in successors.get(pending.pop(), []):
            if vertex not in reached:
                reached.add(vertex)
                pending.append(vertex)
    return spark.createDataFrame([(vertex,) for vertex in reached], "vertex bigint")


def _connected_components(
    spark: SparkSession, edges: DataFrame, hints: Any = None
) -> DataFrame:
    # Hints change how the function runs, never its result.
    del hints
    labels: dict[int, int] = {}

    def find(vertex: int) -> int:
        while labels[vertex] != vertex:
            vertex = labels[vertex]
        return vertex

    for row in edges.collect():
        if row.src is None or row.dst is None:
            continue
        for vertex in (row.src, row.dst):
            labels.setdefault(vertex, vertex)
        first, second = sorted((find(row.src), find(row.dst)))
        labels[second] = first
    return spark.createDataFrame(
        [(vertex, find(vertex)) for vertex in labels], "vertex bigint, label bigint"
    )


_REFERENCES: dict[str, Callable[..., DataFrame]] = {
    "above_then_all": _above_then_all,
    "row_sum": _row_sum,
    "repeat": _repeat,
    "sequence": _sequence,
    "reachable": _reachable,
    "connected_components": _connected_components,
}


def call(spark: Any, name: str, /, *args: Any, **kwargs: Any) -> Any:
    """Calls table function 'name' in Collagen, or its reference implementation
    in local Spark."""
    if isinstance(spark, ConnectSparkSession):
        return table_function(spark, name, *args, **kwargs)
    return _REFERENCES[name](spark, *args, **kwargs)


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    saved = f"t_{uuid.uuid4().hex[:8]}"
    spark.createDataFrame([(1, 2), (2, 3)], ["src", "dst"]).write.mode(
        "error"
    ).saveAsTable(saved)
    return {
        "t": spark.createDataFrame([(1,), (2,), (3,)], ["k"]),
        "u": spark.createDataFrame([(1, 10), (2, 20)], ["a", "b"]),
        "v": spark.createDataFrame([(1, 2), (2, 0)], "k bigint, count int"),
        "edges": spark.createDataFrame(
            [(1, 2), (2, 3), (1, 3), (3, 4), (5, 6)], ["src", "dst"]
        ),
        "saved_edges": spark.read.table(saved),
    }


def cases(
    spark: SparkSession,
    t: DataFrame,
    u: DataFrame,
    v: DataFrame,
    edges: DataFrame,
    saved_edges: DataFrame,
) -> None:
    # Arguments bind by position, then by name, and take their defaults.
    case(call(spark, "sequence", 5))

    case(call(spark, "sequence", 1, 10, step=3))

    case(call(spark, "sequence", start=2, stop=4))

    # A table argument is read twice.
    case(call(spark, "above_then_all", t, threshold=1))

    case(call(spark, "above_then_all", t))

    # A table of unnamed fields takes the argument's columns by position.
    case(call(spark, "row_sum", u))

    # The count is a constant, or a column of the table, by signature.
    case(call(spark, "repeat", t, 2))

    case(call(spark, "repeat", v))

    # The function expands into a recursive loop.
    case(call(spark, "reachable", edges, source=1))

    # Each vertex takes the smallest vertex of its component, edges taken in
    # either direction. Self-loops and duplicate edges change nothing, and edges
    # with a null endpoint are ignored.
    case(call(spark, "connected_components", edges))

    case(
        call(
            spark,
            "connected_components",
            edges.union(
                spark.createDataFrame(
                    [(2, 2), (6, 5), (7, None), (None, 1)], "src bigint, dst bigint"
                )
            ),
        )
    )

    # A constant argument may be an expression: hints, as a map.
    case(
        call(
            spark,
            "connected_components",
            edges,
            hints=F.create_map(F.lit("force_ship_keys"), F.lit("true")),
        )
    )

    # A path converges in fewer iterations than its length.
    case(
        call(
            spark,
            "connected_components",
            spark.range(1, 64).select(
                F.col("id").alias("src"), (F.col("id") + 1).alias("dst")
            ),
        )
    )

    # A table argument is any DataFrame: a saved table, a filtered one, or the
    # result of another call. The result is a DataFrame like any other.
    case(call(spark, "reachable", saved_edges, source=1))

    case(
        call(spark, "reachable", edges.filter("dst != 4"), source=3)
        .join(edges, F.col("vertex") == F.col("src"))
        .groupBy("vertex")
        .count()
    )

    case(call(spark, "above_then_all", call(spark, "sequence", 3).toDF("k")))

    # error: Table function not found: missing
    case(call(spark, "missing"))

    # error: Missing argument: above_then_all(input)
    case(call(spark, "above_then_all", threshold=1))

    # error: Argument must be a constant: above_then_all(threshold)
    case(call(spark, "above_then_all", t, t))

    # error: Arguments match none of the signatures
    case(call(spark, "sequence", None))

    # error: Cannot resolve column: k
    case(call(spark, "above_then_all", u))

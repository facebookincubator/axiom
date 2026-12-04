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


import datetime

from pyspark.sql.connect import functions as F
from pyspark.sql.connect.dataframe import DataFrame

from .collagen_test_base import CollagenTest


def _values(observed_metrics) -> dict[str, list]:
    """Returns the values of 'observed_metrics', by observation name. Fails
    if two observations have the same name."""
    names = [metrics.name for metrics in observed_metrics]
    assert len(names) == len(set(names)), f"Duplicate observation names: {names}"
    return {
        metrics.name: [
            getattr(value, value.WhichOneof("literal_type"))
            for value in metrics.metrics
        ]
        for metrics in observed_metrics
    }


def _observed(df: DataFrame) -> tuple[list[tuple], dict[str, list]]:
    """Returns the rows of 'df', and the observed values the server sent with
    them, by observation name. PySpark 3.4 reads the values only into the
    attributes of a pandas result."""
    pdf = df.toPandas()
    return (
        sorted(pdf.itertuples(index=False, name=None)),
        _values(pdf.attrs.get("observed_metrics", [])),
    )


class ObserveTest(CollagenTest):
    def test_observe(self) -> None:
        """observe() passes its input through and computes its metrics over
        every row of the input, also rows that a filter above drops. A metric
        may be an expression over aggregates. Each observation's values come
        under its own name."""
        df = (
            self._spark.createDataFrame([(1,), (2,), (3,)], ["a"])
            .observe(
                "stats",
                F.count(F.lit(1)).alias("rows"),
                F.count(F.when(F.col("a") > 1, 1)).alias("matching"),
                F.sum("a").alias("total"),
                (F.sum("a") * 2).alias("doubled"),
                (F.max("a") - F.min("a")).alias("range"),
            )
            .filter("a > 1")
            .observe("kept", F.count(F.lit(1)).alias("rows"))
        )

        rows, values = _observed(df)

        self.assertEqual(rows, [(2,), (3,)])
        self.assertEqual(values, {"stats": [3, 2, 6, 12, 2], "kept": [2]})

    def test_observe_write(self) -> None:
        """observe() over a write computes its metrics over the rows written."""
        # PySpark 3.4 drops the values that come with a command, so keep the
        # ones the client receives.
        client = self._spark.client
        execute_and_fetch = client._execute_and_fetch
        observed_metrics = []

        def keep_observed_metrics(req):
            result = execute_and_fetch(req)
            observed_metrics.extend(result[3])
            return result

        client._execute_and_fetch = keep_observed_metrics

        self._spark.createDataFrame([(1,), (2,), (3,)], ["a"]).observe(
            "stats", F.count(F.lit(1)).alias("rows")
        ).writeTo("t").create()

        self.assertEqual(_values(observed_metrics), {"stats": [3]})
        self.assertEqual(self._spark.read.table("t").count(), 3)

    def test_observe_types(self) -> None:
        """Observed decimal, array and date values reach the client."""
        rows, values = _observed(
            self._spark.createDataFrame(
                [(1, datetime.date(2024, 1, 2)), (2, datetime.date(2024, 1, 3))],
                ["a", "d"],
            ).observe(
                "stats",
                F.sum(F.col("a").cast("decimal(10,2)")).alias("total"),
                F.collect_list("a").alias("all"),
                F.max("d").alias("latest"),
            )
        )

        self.assertEqual(len(rows), 2)
        total, all_values, latest = values["stats"]
        self.assertEqual(total.value, "3.00")
        self.assertEqual(
            sorted(element.long for element in all_values.elements), [1, 2]
        )
        self.assertEqual(latest, 19725)

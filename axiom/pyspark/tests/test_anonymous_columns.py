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

# Deviation D1 in spark_connect/docs/Deviations.md.

import re

from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import functions as F

from .collagen_test_base import CollagenTest
from .dataframe_cases import print_schema


class AnonymousColumnsTest(CollagenTest):
    def test_unnamed_column(self) -> None:
        """The column of an expression without an alias is reported as
        <anonymous>, no reference resolves to it, and writing it to a table
        fails."""
        df = self._spark.createDataFrame([(1, 2)], ["k", "a"]).groupBy("k").sum("a")

        self.assertEqual(df.columns, ["k", "<anonymous>"])
        self.assertEqual(
            df.select("k").groupBy("k").agg(F.count("*"), F.col("k")).columns,
            ["k", "<anonymous>", "k"],
        )
        self.assertEqual(
            print_schema(df),
            "root\n"
            " |-- k: long (nullable = true)\n"
            " |-- <anonymous>: long (nullable = true)\n\n",
        )

        for name in ["sum(a)", "<anonymous>"]:
            with self.subTest(name=name):
                with self.assertRaisesRegex(
                    SparkConnectGrpcException,
                    f"Unable to resolve reference: {re.escape(name)}",
                ):
                    df.select(name).collect()

        with self.assertRaisesRegex(
            SparkConnectGrpcException, "A column written to a table must have a name"
        ):
            df.writeTo("t").create()

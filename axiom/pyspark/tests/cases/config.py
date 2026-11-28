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

"""Session settings that spark.conf sets, reads and unsets."""

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    return {}


def cases(spark: SparkSession) -> None:
    spark.conf.set("test.a", "1")
    spark.conf.set("test.b", "2")
    spark.conf.set("test.b", "3")
    spark.conf.set("test.c", "4")
    spark.conf.unset("test.c")

    # A set value, a replaced value, a default, and a missing value.
    case(
        spark.createDataFrame(
            [
                (
                    spark.conf.get("test.a"),
                    spark.conf.get("test.b"),
                    spark.conf.get("test.c", "default"),
                    spark.conf.get("test.c", None) is None,
                )
            ],
            ["a", "b", "c", "missing"],
        )
    )

    # error: Config is not set: test.c
    case(spark.createDataFrame([(spark.conf.get("test.c"),)], ["c"]))

    case(spark.createDataFrame([(spark.conf.isModifiable("test.a"),)], ["modifiable"]))

    # spark.sql.ansi.enabled decides whether an invalid cast returns NULL or
    # fails.
    case(spark.range(1).select(F.lit("abc").cast("int").alias("n")))

    spark.conf.set("spark.sql.ansi.enabled", "true")
    # error: Cannot cast VARCHAR 'abc' to INTEGER
    case(spark.range(1).select(F.lit("abc").cast("int").alias("n")))
    spark.conf.unset("spark.sql.ansi.enabled")

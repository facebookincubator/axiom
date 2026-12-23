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

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession
from pyspark.sql.types import IntegerType, StructField, StructType


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    return {
        "people": spark.createDataFrame(
            [
                ("alice johnson", "alice@example.com"),
                ("bob smith", "BOB@EXAMPLE.COM"),
                ("carol brown", "carol.brown@test.org"),
            ],
            ["name", "email"],
        ),
        "numbers": spark.createDataFrame(
            [
                (1, 10, 20, 30),
                (2, None, 20, 30),
                (3, None, None, 30),
                (4, 10, None, 30),
            ],
            StructType(
                [
                    StructField("id", IntegerType(), False),
                    StructField("a", IntegerType()),
                    StructField("b", IntegerType()),
                    StructField("c", IntegerType()),
                ]
            ),
        ),
    }


def cases(people: DataFrame, numbers: DataFrame, spark: SparkSession) -> None:
    case(
        people.select(
            F.upper(people.name).alias("upper"),
            F.lower(people.email).alias("lower"),
            F.length(people.name).alias("length"),
            F.substring(people.email, 1, 5).alias("prefix"),
        )
    )

    case(people.select(F.split(people.name, " ").alias("parts")))

    case(people.select(F.split(people.name, " ", 100).alias("parts")))

    case(numbers.select("id", (numbers.a * 1.1).alias("scaled")))

    case(numbers.select((numbers.a + numbers.a * 2).alias("x")))

    case(numbers.select(numbers.a, "id"))

    # Aliases name the columns, which may repeat.
    case(numbers.select(numbers.a.alias("x"), (numbers.a + 1).alias("x")))

    case(
        numbers.select(
            F.lit(1).alias("a"),
            F.lit(0.99).alias("b"),
            F.lit("bla").alias("c"),
            F.lit(False).alias("d"),
            F.lit(bytearray(b"raw")).alias("e"),
            F.lit(datetime.date(2025, 1, 1)).alias("f"),
        )
    )

    case(numbers.select("id", F.coalesce("a", "b", "c").alias("first")))

    # Spark casts arguments to a function's declared types: a string to
    # binary, and each float to a string.
    case(people.select(F.md5(people.name).alias("hash")))

    case(
        numbers.select(
            "id",
            F.array_join(
                F.array(numbers.a.cast("float"), F.lit(2.5).cast("float")), ","
            ).alias("joined"),
        )
    )

    # A string and a number unify to a string.
    case(numbers.select("id", F.coalesce(numbers.a, F.lit("none")).alias("a")))

    case(people.select("name").union(numbers.select("id")))

    case(numbers.filter(numbers.a.isNull()))

    case(numbers.filter(numbers.a.isNotNull()))

    case(numbers.select("id", F.isnull("b").alias("b_is_null")))

    strings = spark.createDataFrame([(1, "100"), (2, "-5"), (3, "0")], ["id", "s"])

    case(strings.select("id", strings.s.cast("int").alias("i")))

    # A function that takes any number casts a string to DOUBLE.
    case(strings.select("id", F.abs(strings.s).alias("abs")))

    n = strings.select("id", strings.s.cast("int").alias("n"))

    case(
        n.select(
            "id", F.when(n.n > 0, "positive").otherwise("non-positive").alias("sign")
        )
    )

    case(n.select("id", F.when(n.n > 0, 1).otherwise(0).alias("is_positive")))

    # Division returns DOUBLE; a decimal divided by an integer returns DECIMAL.
    case(spark.range(5, 6).select((F.col("id") / 2).alias("half")))

    case(spark.range(5, 6).select((F.lit(None) / F.col("id")).alias("v")))

    case(spark.range(1).select((F.lit(None) / F.lit(None)).alias("v")))

    decimal = F.lit(1.5).cast("decimal(2,1)")
    case(spark.range(5, 6).select((decimal / F.col("id")).alias("v")))

    # A query that fails while it runs.
    # error: boom
    case(
        spark.range(2).select(
            F.when(F.col("id") > 0, F.raise_error(F.lit("boom"))).alias("v")
        )
    )

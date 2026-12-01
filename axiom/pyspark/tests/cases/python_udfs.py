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

"""Python UDFs, as F.udf makes: the values each type gives a function, the
values a function returns, and where a UDF may appear."""

import datetime
import decimal

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, Row, SparkSession
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# The schema of 't'. Its decimal column is created as a string and cast, since
# createDataFrame with a decimal column fails in Collagen (GF25).
SCHEMA = StructType(
    [
        StructField("id", IntegerType(), False),
        StructField("i", IntegerType()),
        StructField("l", LongType()),
        StructField("d", DoubleType()),
        StructField("s", StringType()),
        StructField("b", BooleanType()),
        StructField("dt", DateType()),
        StructField("ts", TimestampType()),
        StructField("dec", StringType()),
        StructField("bin", BinaryType()),
        StructField("a", ArrayType(IntegerType())),
        StructField("m", MapType(StringType(), IntegerType())),
        StructField(
            "st",
            StructType(
                [StructField("x", IntegerType()), StructField("y", StringType())]
            ),
        ),
        StructField("by", ByteType()),
        StructField("sh", ShortType()),
        StructField("f", FloatType()),
    ]
)

# The columns of each type, other than TIMESTAMP, which GC13 and GC21 cover.
COLUMNS = ["i", "l", "d", "s", "b", "dt", "dec", "bin", "a", "m", "st", "by", "sh", "f"]


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    t = spark.createDataFrame(
        [
            (
                1,
                7,
                10**12,
                1.5,
                "apple",
                True,
                datetime.date(2024, 2, 29),
                datetime.datetime(2024, 2, 29, 12, 30),
                "12.34",
                b"\x00\x01",
                [1, 2, None],
                {"k": 1},
                Row(x=1, y="one"),
                5,
                300,
                1.5,
            ),
            (
                2,
                -3,
                -5,
                -0.25,
                "",
                False,
                datetime.date(1970, 1, 1),
                datetime.datetime(1970, 1, 1, 0, 0),
                "-0.01",
                b"",
                [],
                {},
                Row(x=None, y=None),
                -5,
                -300,
                -0.25,
            ),
            (3, *[None] * (len(SCHEMA) - 1)),
        ],
        SCHEMA,
    )
    return {"t": t.withColumn("dec", t["dec"].cast(DecimalType(10, 2)))}


def cases(t: DataFrame, spark: SparkSession) -> None:
    # Each type passes through a function unchanged.
    identity = {
        column: F.udf(lambda value: value, t.schema[column].dataType)
        for column in COLUMNS
    }
    case(t.select(t.id, *[identity[c](t[c]).alias(c) for c in COLUMNS]))

    # gap: GC13
    case(t.select(t.id, F.udf(lambda value: value, TimestampType())(t.ts).alias("ts")))

    # gap: GC21
    case(t.select(t.id, F.udf(lambda v: v and v.hour, IntegerType())(t.ts).alias("h")))

    # A function sees each type as its Python value.
    type_name = F.udf(lambda value: type(value).__name__, StringType())
    case(t.select(t.id, *[type_name(t[c]).alias(c) for c in COLUMNS]))

    # Functions compute new values of each type.
    case(
        t.select(
            t.id,
            F.udf(lambda v: v * 2 if v is not None else None, IntegerType())(t.i).alias(
                "i"
            ),
            F.udf(lambda v: len(v) if v is not None else None, LongType())(t.s).alias(
                "length"
            ),
            F.udf(lambda v: v and v.upper(), StringType())(t.s).alias("upper"),
            F.udf(lambda v: v is not None and v > 0, BooleanType())(t.d).alias(
                "positive"
            ),
            F.udf(lambda v: v + datetime.timedelta(days=1) if v else None, DateType())(
                t.dt
            ).alias("dt"),
            F.udf(lambda v: v * 2 if v is not None else None, DecimalType(10, 2))(
                t.dec
            ).alias("dec"),
            F.udf(lambda v: v + b"!" if v is not None else None, BinaryType())(
                t.bin
            ).alias("bin"),
            F.udf(
                lambda v: [x for x in v if x is not None] if v is not None else None,
                ArrayType(IntegerType()),
            )(t.a).alias("a"),
            F.udf(
                lambda v: {k + k: n for k, n in v.items()} if v is not None else None,
                MapType(StringType(), IntegerType()),
            )(t.m).alias("m"),
            F.udf(
                lambda v: Row(x=v.y, y=v.x) if v is not None else None,
                StructType(
                    [StructField("x", StringType()), StructField("y", IntegerType())]
                ),
            )(t.st).alias("st"),
        )
    )

    # A return type written as DDL.
    case(
        t.select(
            t.id,
            F.udf(lambda v: v * 2 if v is not None else None, "int")(t.i).alias("i"),
            F.udf(lambda v: [v] if v is not None else None, "array<string>")(t.s).alias(
                "a"
            ),
            F.udf(lambda v: (v, 1) if v is not None else None, "s: string, n: int")(
                t.s
            ).alias("st"),
        )
    )

    # A function of several arguments, and one of none.
    concat = F.udf(lambda s, i: f"{s}-{i}", StringType())
    case(
        t.select(
            t.id,
            concat(t.s, t.i).alias("concat"),
            F.udf(lambda: 42, IntegerType())().alias("answer"),
        )
    )

    # Several UDFs in one select, a UDF over another UDF's result, and the same
    # UDF twice.
    double = F.udf(lambda v: v * 2 if v is not None else None, IntegerType())
    case(
        t.select(
            t.id,
            double(t.i).alias("double"),
            double(double(t.i)).alias("quadruple"),
            double(t.i).alias("again"),
        )
    )

    # A UDF over a SQL expression's result, and a SQL expression over a UDF's.
    case(t.select(t.id, (double(t.i + 1) + 1).alias("x")))

    # A UDF in a filter.
    case(t.filter(double(t.i) > 0).select("id"))

    # gap: GF23
    case(t.select(t.id, F.coalesce(F.lit(0), double(t.i)).alias("c")))

    # gap: GF23
    case(t.select(t.id, F.when(t.i > 0, double(t.i)).alias("w")))

    # A UDF under AND or OR runs on every row.
    case(t.select(t.id, ((t.i > 0) & (double(t.i) > 2)).alias("and")))
    case(t.filter((t.i > 0) | (double(t.i) > 2)).select("id"))

    def registered() -> DataFrame:
        spark.udf.register("double_it", lambda v: v and v * 2, IntegerType())
        return t.select(t.id, F.expr("double_it(i)").alias("d"))

    # gap: GF24
    case(registered())

    # A function's exception fails the query and names the exception.
    fail = F.udf(lambda v: 1 // 0, IntegerType())
    # error: ZeroDivisionError
    case(t.select(fail(t.i)))

    # gap: GF22
    case(t.select(F.udf(lambda v: "x", IntegerType())(t.i)))

    # gap: GF25
    case(
        spark.createDataFrame(
            [(decimal.Decimal("1.5"),)],
            StructType([StructField("dec", DecimalType(10, 2))]),
        )
    )

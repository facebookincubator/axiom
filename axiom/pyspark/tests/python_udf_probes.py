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

"""Probes how Spark 3.4 runs plain Python UDFs: what value each argument type
gives the function, and what each return type makes of the values a function
returns. The output records Spark's behavior for comparison with Velox's Python
worker.

    buck run fbcode//axiom/pyspark/tests:python_udf_probes
"""

import datetime
import decimal
import json
import runpy
import sys

from pyspark.sql import functions as F, Row, SparkSession
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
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
    TimestampNTZType,  # pyrefly: ignore[missing-module-attribute]
    TimestampType,
)

STRUCT = StructType([StructField("a", IntegerType()), StructField("b", StringType())])

# Argument types and a SQL expression producing a value of each.
ARGUMENTS: list[tuple[str, str]] = [
    ("boolean", "true"),
    ("tinyint", "cast(7 as tinyint)"),
    ("smallint", "cast(7 as smallint)"),
    ("int", "7"),
    ("bigint", "7L"),
    ("float", "cast(1.5 as float)"),
    ("double", "1.5D"),
    ("string", "'abc'"),
    ("binary", "X'0102'"),
    ("date", "DATE '2025-01-02'"),
    ("timestamp", "TIMESTAMP '2025-01-02 03:04:05'"),
    ("timestamp_ntz", "TIMESTAMP_NTZ '2025-01-02 03:04:05'"),
    ("decimal(10,2)", "1.25BD"),
    ("array<int>", "array(1, null, 3)"),
    ("map<string,int>", "map('k', 1)"),
    ("struct<a:int,b:string>", "named_struct('a', 1, 'b', 'x')"),
    ("array<struct<a:int,b:string>>", "array(named_struct('a', 1, 'b', 'x'))"),
    ("map<string,array<int>>", "map('k', array(1, 2))"),
]

RETURN_TYPES: list[tuple[str, DataType]] = [
    ("boolean", BooleanType()),
    ("tinyint", ByteType()),
    ("smallint", ShortType()),
    ("int", IntegerType()),
    ("bigint", LongType()),
    ("float", FloatType()),
    ("double", DoubleType()),
    ("string", StringType()),
    ("binary", BinaryType()),
    ("date", DateType()),
    ("timestamp", TimestampType()),
    ("timestamp_ntz", TimestampNTZType()),
    ("decimal(10,2)", DecimalType(10, 2)),
    ("array<int>", ArrayType(IntegerType())),
    ("map<string,int>", MapType(StringType(), IntegerType())),
    ("struct<a:int,b:string>", STRUCT),
]

# Values a function returns, by a name for the report.
RETURN_VALUES: list[tuple[str, object]] = [
    ("None", None),
    ("True", True),
    ("7", 7),
    ("300", 300),
    ("2**40", 2**40),
    ("1.0", 1.0),
    ("1.5", 1.5),
    ("'7'", "7"),
    ("'abc'", "abc"),
    ("b'ab'", b"ab"),
    ("bytearray(b'ab')", bytearray(b"ab")),
    ("Decimal('1.25')", decimal.Decimal("1.25")),
    ("date(2025,1,2)", datetime.date(2025, 1, 2)),
    ("datetime(2025,1,2,3,4,5)", datetime.datetime(2025, 1, 2, 3, 4, 5)),
    ("[1, 2]", [1, 2]),
    ("(1, 'x')", (1, "x")),
    ("{'k': 1}", {"k": 1}),
    ("{'a': 1, 'b': 'x'}", {"a": 1, "b": "x"}),
    ("Row(a=1, b='x')", Row(a=1, b="x")),
]


def describe(value: object) -> str:
    return f"{type(value).__module__}.{type(value).__qualname__}: {value!r}"


def probe_arguments(spark: SparkSession) -> dict[str, str]:
    describe_udf = F.udf(describe, StringType())
    results = {}
    for type_name, expression in ARGUMENTS:
        df = spark.sql(f"SELECT {expression} AS v")
        results[type_name] = df.select(describe_udf("v")).first()[0]
    return results


def probe_returns(spark: SparkSession) -> dict[str, dict[str, str]]:
    df = spark.range(1)
    results: dict[str, dict[str, str]] = {}
    for type_name, data_type in RETURN_TYPES:
        row: dict[str, str] = {}
        for value_name, value in RETURN_VALUES:
            # Bind 'value' per lambda.
            udf = F.udf(lambda _, value=value: value, data_type)
            try:
                result = df.select(udf("id")).first()[0]
                row[value_name] = repr(result)
            except Exception as e:
                lines = str(e).strip().splitlines()
                row[value_name] = (
                    "ERROR: "
                    + next((line for line in reversed(lines) if line.strip()), "")[:160]
                )
        results[type_name] = row
    return results


def probe_map_keys(spark: SparkSession) -> dict[str, str]:
    """Probes map results whose keys differ in Python but are equal once
    converted to the declared key type."""
    udf = F.udf(
        lambda _: {0.1: 1, 0.1000000001: 2}, MapType(FloatType(), IntegerType())
    )
    row = (
        spark.range(1)
        .select(udf("id").alias("m"))
        .select(
            "m",
            F.size("m"),
            F.map_keys("m"),
            F.element_at("m", F.lit(0.1).cast("float")),
        )
        .first()
    )
    return {
        "map": repr(row[0]),
        "size": repr(row[1]),
        "map_keys": repr(row[2]),
        "element_at": repr(row[3]),
    }


def main() -> int:
    # Local Spark starts its Python workers with this binary as the
    # interpreter, as '<binary> -m pyspark.daemon'. Run the module it names,
    # as a dependency-kernel PAR does.
    if len(sys.argv) > 2 and sys.argv[1] == "-m":
        sys.argv = sys.argv[2:]
        runpy.run_module(sys.argv[0], run_name="__main__", alter_sys=True)
        return 0
    return run_probes()


def run_probes() -> int:
    # Spark's Python workers run this module to unpickle the probe UDFs.
    # dataframe_cases imports Spark Connect, whose pandas version check fails
    # in a worker, so only the driver imports it.
    from axiom.pyspark.tests.dataframe_cases import get_local_spark, stop_local_spark

    spark = get_local_spark()
    try:
        report = {
            "spark": spark.version,
            "python": sys.version.split()[0],
            "session_time_zone": spark.conf.get("spark.sql.session.timeZone"),
            "arguments": probe_arguments(spark),
            "returns": probe_returns(spark),
            "map_keys": probe_map_keys(spark),
        }
    finally:
        stop_local_spark()
    print(json.dumps(report, indent=2))
    return 0

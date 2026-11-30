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


# Writes with df.writeTo to a partitioned table. Local Spark has only v1
# tables, which df.writeTo cannot append to or overwrite, so the cases check
# only Collagen.

import uuid
from typing import Any

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession

CATALOG = "local-hive"
COMPARE_WITH_SPARK = False


def _name() -> str:
    return f"t_{uuid.uuid4().hex[:8]}"


def _events(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, ["id", "value", "ds"])


def _overwrite_partitions(df: DataFrame, table: str) -> None:
    # PySpark 3.4 Connect's overwritePartitions() sets a mode that its own plan
    # rejects, "overwrite_partitions"; the plan accepts "overwrite_partition".
    # A Spark Connect writer, whose internals the classic stubs do not describe.
    writer: Any = df.writeTo(table)
    writer._write.mode = "overwrite_partition"
    writer._spark.client.execute_command(writer._write.command(writer._spark.client))


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    return {"events": _events(spark, [(1, "a", "2025-01-01"), (2, "b", "2025-01-02")])}


def cases(spark: SparkSession, events: DataFrame) -> None:
    table = _name()
    # count 0
    case(events.writeTo(table).partitionedBy(F.col("ds")).create())

    # Append matches columns by name.
    # count 0
    case(
        _events(spark, [(3, "c", "2025-01-03")])
        .select("ds", "value", "id")
        .writeTo(table)
        .append()
    )

    # count 3
    case(spark.read.table(table))

    # gap: GF29 Partition already exists
    case(_events(spark, [(4, "d", "2025-01-01")]).writeTo(table).append())

    # overwritePartitions replaces the rows of the partitions it writes and keeps
    # the others.
    # count 0
    case(_overwrite_partitions(_events(spark, [(5, "e", "2025-01-01")]), table))

    # count 3
    case(spark.read.table(table))

    # count 1
    case(
        spark.read.table(table).filter(
            (F.col("ds") == "2025-01-01") & (F.col("id") == 5)
        )
    )

    unpartitioned = _name()
    # count 0
    case(events.writeTo(unpartitioned).create())

    # error: df.writeTo overwritePartitions must write to a partitioned table
    case(_overwrite_partitions(_events(spark, [(5, "e", "2025-01-01")]), unpartitioned))

    # count 2
    case(spark.read.table(unpartitioned))

    qualified = _name()
    # count 0
    case(events.writeTo(f"`local-hive`.default.{qualified}").create())

    # count 2
    case(spark.read.table(qualified))

    # error: Catalog not found: nope
    case(events.writeTo(f"nope.default.{_name()}").create())

    # error: Unable to resolve reference: day
    case(events.writeTo(_name()).partitionedBy(F.col("day")).create())

    # error: Duplicate partition column: ds
    case(events.writeTo(_name()).partitionedBy(F.col("ds"), F.col("ds")).create())

    # error: Write option is not supported: partitioned_by
    case(events.writeTo(_name()).option("partitioned_by", "ds").create())

    # error: Write options are not supported when writing to an existing table
    case(events.writeTo(table).option("format", "orc").append())

    # A table partitioned by ds and bucketed by id. Hive puts a small
    # non-negative BIGINT v in bucket v % 4, and $bucket reads it back.
    bucketed = _name()
    # count 0
    case(
        events.writeTo(bucketed).partitionedBy(F.col("ds"), F.bucket(4, "id")).create()
    )

    # count 2
    case(spark.read.table(bucketed))

    # count 0
    case(spark.read.table(bucketed).filter(F.col("$bucket") != F.col("id") % 4))

    # error: Unable to resolve reference: day
    case(events.writeTo(_name()).partitionedBy(F.bucket(4, "day")).create())

    # error: A partition column cannot also be a bucket column: id
    case(events.writeTo(_name()).partitionedBy(F.col("id"), F.bucket(4, "id")).create())

    # gap: GF28 Multiple bucket transforms are not supported
    case(
        events.writeTo(_name())
        .partitionedBy(F.bucket(4, "id"), F.bucket(2, "value"))
        .create()
    )

    # gap: GF28
    case(events.writeTo(_name()).partitionedBy(F.bucket(3, "id")).create())

    # gap: GF28 Partition transforms other than bucket are not supported
    case(events.writeTo(_name()).partitionedBy(F.years("ds")).create())

    # gap: GF28 Table properties are not supported
    case(events.writeTo(_name()).tableProperty("owner", "me").create())

    # gap: GF28 df.writeTo mode is not supported: MODE_REPLACE
    case(events.writeTo(table).replace())

    # gap: GF28 df.writeTo mode is not supported: MODE_CREATE_OR_REPLACE
    case(events.writeTo(table).createOrReplace())

    # gap: GF28 df.writeTo mode is not supported: MODE_OVERWRITE
    case(events.writeTo(table).overwrite(F.lit(True)))

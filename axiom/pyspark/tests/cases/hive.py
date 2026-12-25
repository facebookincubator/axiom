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


# Tables that setup() writes to the catalog and reads back.

import os
import tempfile
import uuid

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession

CATALOG = "local-hive"


def _name() -> str:
    return f"t_{uuid.uuid4().hex[:8]}"


def _write(spark: SparkSession, rows: list[tuple], columns: list[str]) -> str:
    name = _name()
    spark.createDataFrame(rows, columns).write.mode("error").saveAsTable(name)
    return name


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    people = _write(
        spark,
        [(1, "John", "Doe", 30), (2, "Jane", "Smith", 25), (3, "Carol", "Brown", 41)],
        ["id", "first_name", "last_name", "age"],
    )
    sales = _write(
        spark,
        [("A", 10), ("A", 20), ("B", 30), ("B", 40), ("C", 50)],
        ["category", "amount"],
    )
    numbers = _write(spark, [(i, i * 10) for i in range(100)], ["id", "value"])

    appended = _write(spark, [(1, "first")], ["id", "value"])
    spark.createDataFrame([(2, "second")], ["id", "value"]).write.mode(
        "append"
    ).saveAsTable(appended)

    return {
        name: spark.read.table(table)
        for name, table in [
            ("people", people),
            ("sales", sales),
            ("numbers", numbers),
            ("appended", appended),
        ]
    }


def cases(
    spark: SparkSession,
    people: DataFrame,
    sales: DataFrame,
    numbers: DataFrame,
    appended: DataFrame,
) -> None:
    case(people)

    case(people.select("first_name", "age"))

    # 'db.t.*' expands to the columns of table 't'.
    table = _write(spark, [(1, "a")], ["id", "value"])
    case(spark.read.table(table).select(f"default.{table}.*"))

    # gap: GF41 Unable to resolve reference: _metadata
    case(people.select("_metadata.*"))

    case(numbers.filter(F.col("value") > 950))

    case(sales.groupBy("category").agg(F.sum("amount").alias("total")))

    # count
    case(numbers.limit(10))

    case(appended)

    # The rows of each file: each write to 'appended' adds a file.
    case(appended.groupBy("_metadata.file_path").count().select("count"))

    case(
        people.select(
            "id",
            (F.length("_metadata.file_path") > 0).alias("has_path"),
            (F.col("_metadata.file_size") > 0).alias("has_size"),
        )
    )

    # Metadata fields in SQL text.
    case(people.select("id", F.expr("_metadata.file_size > 0").alias("has_size")))

    # A filter keeps the file path available above it.
    case(
        numbers.filter(F.col("value") > 500)
        .filter(F.length("_metadata.file_path") > 0)
        .agg(F.count("*").alias("rows"))
    )

    # Projections keep the file path available above them.
    has_path = (F.length("_metadata.file_path") > 0).alias("has_path")
    case(people.select("id").select("id", has_path))
    case(people.drop("age").select("id", has_path))
    case(people.withColumn("x", F.lit(1)).select("id", has_path))
    case(people.withColumnsRenamed({"age": "years"}).select("id", has_path))
    case(people.toDF("a", "b", "c", "d").select("a", has_path))

    # gap: GF35 Metadata field is not available in the current input: file_path
    case(people.distinct().select("id", has_path))

    # A USING join drops the metadata columns in Spark too.
    # error: Metadata field is not available in the current input: file_path
    case(people.join(people.select("id"), "id").select("id", has_path))

    # A set operation combines the visible columns of its inputs, without the
    # metadata columns a table read carries, as in Spark.
    forward = numbers.select(F.col("id").alias("a"), F.col("value").alias("b"))
    backward = numbers.select(F.col("value").alias("a"), F.col("id").alias("b"))
    case(forward.unionByName(backward))
    case(forward.union(backward))

    # error: Metadata field is not available in the current input: file_path
    case(people.intersect(people).select("id", has_path))

    # error: Metadata field is not available in the current input: file_path
    case(people.exceptAll(people.filter("id = 1")).select("id", has_path))

    # gap: GF26
    case(people.select("_metadata.file_name"))

    # A table's hidden columns by name. They are Axiom's, so these cases check
    # only Collagen. $path holds what _metadata.file_path reads.
    # count 0
    case(people.filter(F.col("$path") != F.col("_metadata.file_path")))

    # Hidden columns by name in SQL text.
    # count 3
    case(people.filter("`$path` = _metadata.file_path"))

    # A hidden column of a DataFrame, as df["$path"].
    # count 3
    case(people.select(people["$path"]))

    # A column of the relation takes precedence over a hidden column of the same
    # name.
    case(people.withColumnRenamed("first_name", "$path").select("$path"))

    # Each table of a join has its own $path.
    # error: Reference is ambiguous: $path
    case(numbers.join(appended, numbers.id == appended.id).select(F.col("$path")))

    # count 2
    case(numbers.join(appended, numbers.id == appended.id).select(numbers["$path"]))

    # A DataFrame's metadata reads the files of that DataFrame: the two tables
    # have no file in common, so all 200 pairs of rows pass. Local Spark fails
    # on this query with a ClassCastException, so the case checks only
    # Collagen.
    # count 200
    case(
        numbers.join(
            appended,
            numbers["_metadata.file_path"] != appended["_metadata.file_path"],
        ).select(numbers.id.alias("number"), appended.id.alias("appended"))
    )

    case(numbers.join(appended, numbers.id == appended.id))

    # error: Metadata field is ambiguous: file_path
    case(numbers.join(appended, F.length("_metadata.file_path") > 0))

    # A table partitioned by a column has the column last.
    partitioned = _name()
    case(
        spark.createDataFrame(
            [("2025-01-01", 1, "a"), ("2025-01-02", 2, "b")], ["ds", "id", "value"]
        )
        .writeTo(partitioned)
        .using("parquet")
        .partitionedBy(F.col("ds"))
        .create()
    )

    case(spark.read.table(partitioned))

    qualified = _name()
    case(people.write.saveAsTable(f"default.{qualified}"))

    case(spark.read.table(qualified))

    # gap: GF10 df.write.partitionBy is not supported
    case(sales.write.partitionBy("category").saveAsTable(_name()))

    # A bucketed table. Hive puts a small non-negative BIGINT v in bucket v % 4,
    # and $bucket reads back the bucket of each row's file.
    bucketed = _name()
    case(numbers.write.bucketBy(4, "id").saveAsTable(bucketed))

    # count 25
    case(spark.read.table(bucketed).filter(F.col("$bucket") == 1))

    # count 0
    case(spark.read.table(bucketed).filter(F.col("$bucket") != F.col("id") % 4))

    # A bucketed table sorted within each bucket.
    sorted_buckets = _name()
    case(numbers.write.bucketBy(4, "id").sortBy("value").saveAsTable(sorted_buckets))

    # count 0
    case(spark.read.table(sorted_buckets).filter(F.col("$bucket") != F.col("id") % 4))

    # error: df.write.sortBy requires bucketBy
    case(numbers.write.sortBy("value").saveAsTable(_name()))

    # gap: GF10 Bucketing an existing table is not supported
    case(numbers.write.bucketBy(4, "id").mode("append").saveAsTable(bucketed))

    # gap: GF10
    case(numbers.write.bucketBy(3, "id").saveAsTable(_name()))

    # gap: GF10 df.write.insertInto is not supported
    case(sales.write.insertInto(_write(spark, [("A", 1)], ["category", "amount"])))

    # gap: GF10 df.write with mode overwrite is not supported
    case(sales.write.mode("overwrite").saveAsTable(_name()))

    # gap: GF10 df.write with mode ignore is not supported
    case(sales.write.mode("ignore").saveAsTable(_name()))

    # gap: GF10 Writing to a path is not supported
    case(sales.write.parquet(os.path.join(tempfile.mkdtemp(), "sales")))

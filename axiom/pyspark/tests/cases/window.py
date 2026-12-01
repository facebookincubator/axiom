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


# Window functions: Column.over(Window...).

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, functions as F, SparkSession, Window


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    return {
        "sales": spark.createDataFrame(
            [
                ("east", 1, 10.0),
                ("east", 2, 20.0),
                ("east", 3, None),
                ("east", 4, 20.0),
                ("west", 1, 5.0),
                ("west", 2, 15.0),
                (None, 1, 7.0),
            ],
            ["region", "day", "amount"],
        ),
    }


def cases(sales: DataFrame) -> None:
    s = sales
    by_region = Window.partitionBy("region")
    by_day = by_region.orderBy("day")

    case(s.withColumn("n", F.row_number().over(by_day)))

    # Ties on amount, and a NULL amount, under each ranking function.
    by_amount = by_region.orderBy(F.col("amount").desc_nulls_last())
    case(
        s.select(
            "region",
            "day",
            F.rank().over(by_amount).alias("rank"),
            F.dense_rank().over(by_amount).alias("dense_rank"),
        )
    )

    # Without ORDER BY the frame is the whole partition; with it, the frame
    # ends at the current row's peers.
    case(s.withColumn("total", F.sum("amount").over(by_region)))
    case(s.withColumn("running", F.sum("amount").over(by_day)))

    case(s.withColumn("moving", F.sum("amount").over(by_day.rowsBetween(-1, 1))))
    case(
        s.withColumn(
            "to_end",
            F.sum("amount").over(
                by_day.rowsBetween(Window.currentRow, Window.unboundedFollowing)
            ),
        )
    )
    case(s.withColumn("range", F.sum("amount").over(by_day.rangeBetween(-1, 0))))
    case(
        s.withColumn(
            "range_desc",
            F.sum("amount").over(
                by_region.orderBy(F.col("day").desc()).rangeBetween(-1, 1)
            ),
        )
    )

    case(
        s.select(
            "region",
            "day",
            F.lag("amount").over(by_day).alias("previous"),
            F.lead("amount", 2).over(by_day).alias("after_next"),
        )
    )

    # An offset beyond the INTEGER range.
    case(s.withColumn("range", F.sum("amount").over(by_day.rangeBetween(-(2**40), 0))))

    # RANGE offsets over narrow integer keys.
    by_tinyint_day = by_region.orderBy(F.col("day").cast("tinyint"))
    case(
        s.withColumn("range", F.sum("amount").over(by_tinyint_day.rangeBetween(-1, 0)))
    )
    by_smallint_day = by_region.orderBy(F.col("day").cast("smallint"))
    case(
        s.withColumn("range", F.sum("amount").over(by_smallint_day.rangeBetween(-1, 0)))
    )

    # The first row of each partition.
    case(
        s.withColumn(
            "_rank",
            F.row_number().over(
                by_region.orderBy(
                    F.col("amount").desc_nulls_last(), F.col("day").desc()
                )
            ),
        )
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

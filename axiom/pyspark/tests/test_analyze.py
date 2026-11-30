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

# Analyze requests other than explain, which test_explain.py covers.

import contextlib
import datetime
import io

from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql import DataFrame, types as T
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame

from .collagen_test_base import CollagenTest
from .dataframe_cases import get_local_spark, Session

# Every field, element and map value is nullable, as in Collagen's schemas.
_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("flag", T.BooleanType()),
        T.StructField("tiny", T.ByteType()),
        T.StructField("small", T.ShortType()),
        T.StructField("ratio", T.FloatType()),
        T.StructField("tags", T.ArrayType(T.StringType())),
        T.StructField("counts", T.MapType(T.StringType(), T.IntegerType())),
        T.StructField(
            "nested",
            T.StructType(
                [
                    T.StructField("score", T.DoubleType()),
                    T.StructField(
                        "items",
                        T.ArrayType(
                            T.StructType([T.StructField("ok", T.BooleanType())])
                        ),
                    ),
                ]
            ),
        ),
        T.StructField("day", T.DateType()),
        T.StructField("at", T.TimestampType()),
        T.StructField("raw", T.BinaryType()),
        T.StructField("nothing", T.NullType()),
    ]
)


def _frame(spark: Session) -> DataFrame | ConnectDataFrame:
    """Returns a one-row DataFrame with every type in _SCHEMA, and a decimal."""
    df = spark.createDataFrame(
        [
            (
                1,
                True,
                1,
                1,
                1.5,
                ["a"],
                {"x": 1},
                (1.0, [(True,)]),
                datetime.date(2025, 1, 1),
                datetime.datetime(2025, 1, 1),
                bytearray(b"x"),
                None,
            )
        ],
        _SCHEMA,
    )
    return df.selectExpr(*df.columns, "cast(id as decimal(10, 2)) as price")


def _print_schema(df: DataFrame | ConnectDataFrame) -> str:
    with contextlib.redirect_stdout(io.StringIO()) as out:
        df.printSchema()
    return out.getvalue()


class AnalyzeTest(CollagenTest):
    def test_print_schema(self) -> None:
        """printSchema prints the same tree as Spark."""
        self.assertEqual(
            _print_schema(_frame(self._spark)), _print_schema(_frame(get_local_spark()))
        )

    def test_cache(self) -> None:
        """Caching a DataFrame keeps its rows."""
        df = self._spark.createDataFrame([(1,), (2,)], ["id"])
        self.assertEqual(df.cache().count(), 2)
        self.assertEqual(df.unpersist().count(), 2)

    def test_unsupported(self) -> None:
        """An analyze request Collagen does not implement fails with its name."""
        df = self._spark.createDataFrame([(1,)], ["id"])
        with self.assertRaisesRegex(
            SparkConnectGrpcException, "Analyze request is not supported: is_local"
        ):
            df.isLocal()

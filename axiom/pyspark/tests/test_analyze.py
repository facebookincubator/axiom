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
from pyspark.sql import DataFrame
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame

from .collagen_test_base import CollagenTest
from .dataframe_cases import get_local_spark, Session

_SCHEMA = (
    "id bigint, "
    "flag boolean, "
    "tiny tinyint, "
    "small smallint, "
    "ratio float, "
    "tags array<string>, "
    "counts map<string, int>, "
    "nested struct<score: double, "
    "items: array<struct<ok: boolean>>>, "
    "day date, "
    "at timestamp, "
    "raw binary, "
    "nothing void"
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

    def test_ddl_schema_constraints(self) -> None:
        """Columns have no nullability or metadata (gap GC30)."""
        schema = "id int NOT NULL, name string COMMENT 'full name'"

        def fields(spark: Session) -> list[tuple[bool, dict[str, str]]]:
            df = spark.createDataFrame([(1, "a")], schema)
            return [(f.nullable, f.metadata) for f in df.schema.fields]

        self.assertEqual(
            fields(get_local_spark()), [(False, {}), (True, {"comment": "full name"})]
        )
        self.assertEqual(fields(self._spark), [(True, {}), (True, {})])
        self.assertFalse(get_local_spark().range(1).schema["id"].nullable)
        self.assertTrue(self._spark.range(1).schema["id"].nullable)

    def test_ddl_schema_casts(self) -> None:
        """Values that do not fit a DDL schema are cast (gap GC31)."""
        for rows, schema, spark_error, expected in [
            ([("12",)], "id int", "can not accept object '12'", [(12,)]),
            ([(None,)], "id int NOT NULL", "not nullable, but got None", [(None,)]),
        ]:
            with self.subTest(schema=schema):
                with self.assertRaisesRegex(Exception, spark_error):
                    get_local_spark().createDataFrame(rows, schema).collect()
                df = self._spark.createDataFrame(rows, schema)
                self.assertEqual([tuple(row) for row in df.collect()], expected)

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

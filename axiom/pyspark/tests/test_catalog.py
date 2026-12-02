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

# spark.catalog requests.

from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect.session import SparkSession

from .collagen_test_base import CollagenTest


class CatalogTest(CollagenTest):
    def options(self) -> dict[str, str | int]:
        return {"catalog": "tpch", "schema": "tiny"}

    def test_current_database(self) -> None:
        """Unqualified names resolve in the session's current database, the
        server's schema until setCurrentDatabase changes it to a database the
        catalog has."""
        catalog = self._spark.catalog

        self.assertEqual(catalog.currentDatabase(), "tiny")
        self.assertEqual(self._spark.read.table("supplier").count(), 100)
        with self.assertRaisesRegex(
            SparkConnectGrpcException, "Database does not exist: nope"
        ):
            catalog.setCurrentDatabase("nope")
        self.assertEqual(catalog.currentDatabase(), "tiny")

        catalog.setCurrentDatabase("sf1")
        self.assertEqual(catalog.currentDatabase(), "sf1")
        self.assertEqual(self._spark.read.table("supplier").count(), 10_000)

        # Other sessions keep the server's schema.
        other = SparkSession.builder.remote(self._server.url).getOrCreate()
        self.assertEqual(other.catalog.currentDatabase(), "tiny")
        other.stop()

    def test_unsupported(self) -> None:
        with self.assertRaisesRegex(
            SparkConnectGrpcException,
            r"spark.catalog request is not supported: list_tables \(4\)",
        ):
            self._spark.catalog.listTables()

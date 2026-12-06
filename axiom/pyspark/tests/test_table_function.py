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

import pyspark.sql.connect.proto as proto
from axiom.spark_connect.table_function_pb2 import (
    TableFunctionArgument,
    TableFunctionCall,
)
from google.protobuf.message import Message
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect.client import SparkConnectClient
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.plan import LogicalPlan

from .collagen_test_base import CollagenTest


class _ExtensionPlan(LogicalPlan):
    """A relation whose extension is 'message', as given."""

    def __init__(self, message: Message) -> None:
        super().__init__(None)
        self._message = message

    def plan(self, session: SparkConnectClient) -> proto.Relation:
        relation = self._create_proto_relation()
        relation.extension.Pack(self._message)
        return relation


class TableFunctionTest(CollagenTest):
    def test_invalid_extensions(self) -> None:
        """The server rejects a relation extension of an unknown type or a
        malformed call."""
        for message, error in [
            (TableFunctionArgument(), "Relation extension not supported"),
            (
                TableFunctionCall(
                    name="sequence",
                    arguments=[TableFunctionArgument()],
                ),
                "Argument has no value: #1",
            ),
            (
                TableFunctionCall(
                    name="sequence",
                    arguments=[TableFunctionArgument(relation=b"\xff")],
                ),
                "Table argument must be a serialized spark.connect.Relation: #1",
            ),
            (
                TableFunctionCall(
                    name="sequence",
                    arguments=[TableFunctionArgument(name="stop", literal=b"\xff")],
                ),
                "Constant argument must be a serialized "
                "spark.connect.Expression.Literal: stop",
            ),
        ]:
            with self.subTest(error=error):
                with self.assertRaisesRegex(SparkConnectGrpcException, error):
                    DataFrame.withPlan(_ExtensionPlan(message), self._spark).collect()

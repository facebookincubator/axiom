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

"""Calls a table function that Collagen registered, as a DataFrame:

from axiom.pyspark.table_function import table_function

numbers = table_function(spark, "sequence", 1, 10, step=3)

Arguments bind as in SQL: positional ones in parameter order, then named ones
by name. Each DataFrame argument is a table argument; any other is a constant:
a Column that reads no columns, such as F.create_map(F.lit("k"), F.lit("v")),
or a Python value, sent as a literal.
"""

from typing import Any

import pyspark.sql.connect.proto as proto
from axiom.spark_connect.table_function_pb2 import (
    TableFunctionArgument,
    TableFunctionCall,
)
from pyspark.sql.connect.client import SparkConnectClient
from pyspark.sql.connect.column import Column
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.expressions import LiteralExpression
from pyspark.sql.connect.plan import LogicalPlan
from pyspark.sql.connect.session import SparkSession


def table_function(
    spark: SparkSession, name: str, /, *args: Any, **kwargs: Any
) -> DataFrame:
    """Returns the result of calling table function 'name' with positional
    arguments 'args' and named arguments 'kwargs'. 'spark' and 'name' are
    positional only, so an argument may be named 'spark' or 'name'."""
    arguments: list[tuple[str | None, Any]] = [(None, value) for value in args]
    arguments.extend(kwargs.items())
    return DataFrame.withPlan(_TableFunctionPlan(name, arguments), spark)


class _TableFunctionPlan(LogicalPlan):
    def __init__(self, name: str, arguments: list[tuple[str | None, Any]]) -> None:
        super().__init__(None)
        self._name = name
        self._arguments = arguments

    def plan(self, session: SparkConnectClient) -> proto.Relation:
        call = TableFunctionCall(name=self._name)
        for position, (name, value) in enumerate(self._arguments, start=1):
            argument = TableFunctionArgument()
            if name is not None:
                argument.name = name
            if isinstance(value, DataFrame):
                if value._plan is None:
                    raise ValueError(f"Table argument {name or position} has no plan")
                argument.relation = value._plan.plan(session).SerializeToString()
            else:
                expression = (
                    value._expr
                    if isinstance(value, Column)
                    else LiteralExpression._from_value(value)
                )
                argument.expression = expression.to_plan(session).SerializeToString()
            call.arguments.append(argument)
        relation = self._create_proto_relation()
        relation.extension.Pack(call)
        return relation

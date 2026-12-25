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

"""Axiom's EXPLAIN of a DataFrame, or of the writes a block sends, on Collagen:

from axiom.pyspark.explain import explain, explain_writes

print(explain(df, type="OPTIMIZED", settings={"last_pass": "PLAN_PHYSICAL"}))
print(explain(df, analyze=True))

with explain_writes(spark) as reports:
    df.writeTo("t").create()
print(reports[0])
"""

import contextlib
from collections.abc import Callable, Iterator
from typing import Any

import pyspark.sql.connect.proto as proto
from axiom.spark_connect.explain_pb2 import AxiomExplain
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.session import SparkSession


def explain(
    df: DataFrame,
    type: str = "EXECUTABLE",
    format: str = "TEXT",
    analyze: bool = False,
    settings: dict[str, str] | None = None,
    verbose: bool = False,
) -> str:
    """Returns what Axiom's EXPLAIN prints for 'df', as the Axiom CLI prints
    EXPLAIN (TYPE <type> WITH (<settings>), FORMAT <format>), or EXPLAIN
    ANALYZE when 'analyze' is set, with VERBOSE when 'verbose' is. 'type' and
    'format' are matched ignoring case."""
    client = df.sparkSession.client
    if df._plan is None:
        raise ValueError("The DataFrame has no plan to explain")
    message = AxiomExplain(
        plan=df._plan.to_proto(client).SerializeToString(),
        type=type.upper(),
        format=format.upper(),
        analyze=analyze,
        settings=settings or {},
        verbose=verbose,
    )
    return _explain_text(client.execute_command, message)


# Marks the execute_command an open explain_writes block installed.
_EXPLAIN_WRITES_MARK = "_axiom_explain_writes"


@contextlib.contextmanager
def explain_writes(
    spark: SparkSession,
    *,
    type: str = "EXECUTABLE",
    format: str = "TEXT",
    analyze: bool = True,
    settings: dict[str, str] | None = None,
    verbose: bool = False,
) -> Iterator[list[str]]:
    """Within the block, sends each DataFrame write 'spark' sends, from
    df.writeTo() or df.write, as Axiom's EXPLAIN with the options explain()
    takes, passed by keyword, and appends the text to the list it yields. With 'analyze', the
    default, each write runs and commits under EXPLAIN ANALYZE; otherwise it
    doesn't run. Either way its writer call returns nothing. Other commands,
    SQL writes included, run unchanged. The block patches the session's client,
    so it covers writes from every thread that uses the session. Only one block
    can be open on a session at a time, and blocks on a session must be opened
    from one thread."""
    client = spark.client
    original_execute_command = client.execute_command
    if getattr(original_execute_command, _EXPLAIN_WRITES_MARK, False):
        raise RuntimeError(
            "explain_writes is already open on this session: blocks must not overlap"
        )
    reports: list[str] = []

    def execute_with_explain(
        command: proto.Command, *args: Any, **kwargs: Any
    ) -> tuple[Any, dict[str, Any]]:
        if not (
            command.HasField("write_operation")
            or command.HasField("write_operation_v2")
        ):
            return original_execute_command(command, *args, **kwargs)
        message = AxiomExplain(
            plan=proto.Plan(command=command).SerializeToString(),
            type=type.upper(),
            format=format.upper(),
            analyze=analyze,
            settings=settings or {},
            verbose=verbose,
        )
        reports.append(
            _explain_text(original_execute_command, message, *args, **kwargs)
        )
        return None, {}

    setattr(execute_with_explain, _EXPLAIN_WRITES_MARK, True)
    client.execute_command = execute_with_explain
    try:
        yield reports
    finally:
        client.execute_command = original_execute_command


def _explain_text(
    execute_command: Callable[..., tuple[Any, dict[str, Any]]],
    message: AxiomExplain,
    *args: Any,
    **kwargs: Any,
) -> str:
    """Sends 'message', with any further arguments 'execute_command' takes, and
    returns the EXPLAIN text Collagen returns."""
    command = proto.Command()
    command.extension.Pack(message)
    result, _ = execute_command(command, *args, **kwargs)
    if result is None:
        raise RuntimeError("Collagen returned no EXPLAIN text")
    return str(result.iloc[0, 0])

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

"""Axiom's EXPLAIN of a DataFrame that runs on Collagen:

from axiom.pyspark.explain import explain

print(explain(df, type="OPTIMIZED", settings={"last_pass": "PLAN_PHYSICAL"}))
print(explain(df, analyze=True))
"""

import pyspark.sql.connect.proto as proto
from axiom.pyspark.explain_pb2 import AxiomExplain
from pyspark.sql.connect.dataframe import DataFrame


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
    command = proto.Command()
    command.extension.Pack(message)
    result, _ = client.execute_command(command)
    if result is None:
        raise RuntimeError("Collagen returned no EXPLAIN text")
    return str(result.iloc[0, 0])

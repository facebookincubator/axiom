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

"""Archives spark.archives lists for workers to unpack."""

from axiom.pyspark.tests.dataframe_cases import case
from pyspark.sql import DataFrame, SparkSession

# Rejecting archives is a limit of this deployment, which Spark does not share.
COMPARE_WITH_SPARK = False


def setup(spark: SparkSession) -> dict[str, DataFrame]:
    return {}


def cases(spark: SparkSession) -> None:
    spark.conf.set("spark.archives", "file:///tmp/deps.zip#deps")
    # error: Queries with custom packages are not supported in this deployment
    case(spark.range(1))
    spark.conf.unset("spark.archives")

    # count 1
    case(spark.range(1))

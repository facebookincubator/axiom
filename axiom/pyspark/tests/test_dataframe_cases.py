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

"""Runs the case files in cases/ against Collagen and local Spark. See
README.md for the file format."""

from __future__ import annotations

from parameterized import parameterized

from .collagen_test_base import CollagenTest
from .dataframe_cases import (
    case_file,
    case_file_names,
    catalog,
    check,
    compares_with_spark,
    get_local_spark,
    run_cases,
    stop_local_spark,
)


class DataFrameCasesTest(CollagenTest):
    """Runs each case file as its own test, with a Collagen server that reads
    from the file's catalog."""

    def options(self) -> dict[str, str | int]:
        name = self._testMethodName.removeprefix("test_")
        catalog_name, schema = catalog(case_file(name))
        return {"catalog": catalog_name, "schema": schema}

    @parameterized.expand(
        case_file_names(),
        name_func=lambda func, num, param: f"test_{param.args[0]}",
    )
    def test(self, name: str) -> None:
        module = case_file(name)
        spark = get_local_spark() if compares_with_spark(module) else None
        for case in run_cases(module, self._spark, spark):
            with self.subTest(f"{name}.py:{case.line}"):
                check(self, case)


def tearDownModule() -> None:
    stop_local_spark()

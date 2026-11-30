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


import contextlib
import io
import re
from typing import Any

from pyspark.errors.exceptions.connect import SparkConnectGrpcException

from .collagen_test_base import CollagenTest


_LOGICAL = "== Axiom Logical Plan =="
_OPTIMIZED = "== Axiom Optimized Plan =="
_SUMMARY = "== Velox Plan Summary =="
_PHYSICAL = "== Velox Physical Plan (MultiFragmentPlan) =="


class ExplainTest(CollagenTest):
    def setUp(self) -> None:
        super().setUp()
        self._df = self._spark.createDataFrame([(1, "a")], ["id", "name"])

    def sections(self, *args: Any, **kwargs: Any) -> dict[str, str]:
        """Returns the sections df.explain prints with 'args' and 'kwargs', each
        header mapped to its body, in order."""
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self._df.explain(*args, **kwargs)
        # ['', header, body, header, body, ...]
        parts = re.split(r"^(== .* ==)$", out.getvalue(), flags=re.MULTILINE)
        sections = dict(zip(parts[1::2], parts[2::2]))
        for header, body in sections.items():
            self.assertTrue(body.strip(), f"Empty section: {header}")
        return sections

    def test_modes(self) -> None:
        """Each explain mode prints its own sections."""
        self.assertEqual(list(self.sections(mode="simple")), [_PHYSICAL])
        self.assertEqual(list(self.sections(mode="extended")), [_LOGICAL, _PHYSICAL])
        self.assertEqual(list(self.sections(mode="formatted")), [_SUMMARY, _PHYSICAL])

        cost = self.sections(mode="cost")
        self.assertEqual(list(cost), [_OPTIMIZED])
        self.assertIn("Estimate", cost[_OPTIMIZED])

    def test_extended(self) -> None:
        """'extended' picks between the simple and extended modes, and a string
        names a mode."""
        self.assertEqual(list(self.sections()), [_PHYSICAL])
        self.assertEqual(list(self.sections(True)), [_LOGICAL, _PHYSICAL])
        self.assertEqual(list(self.sections(extended=False)), [_PHYSICAL])
        self.assertEqual(list(self.sections("cost")), [_OPTIMIZED])

    def test_codegen(self) -> None:
        """Velox does not generate code, so the codegen mode fails."""
        with self.assertRaisesRegex(
            SparkConnectGrpcException,
            "df.explain mode codegen is not supported: Velox does not generate code",
        ):
            self.sections(mode="codegen")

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
import json
import re
import uuid
from typing import Any

from axiom.pyspark.explain import explain, explain_writes
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import functions as F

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

    def test_axiom_types(self) -> None:
        """Axiom's EXPLAIN prints each type it supports."""
        self.assertIn("Values", explain(self._df, type="logical"))
        self.assertIn("digraph", explain(self._df, type="LOGICAL", format="graphviz"))
        self.assertIn("Estimate", explain(self._df, type="optimized"))
        self.assertIn("Fragment", explain(self._df))
        self.assertIn("inputTableColumnInfos", json.loads(explain(self._df, type="io")))
        self.assertEqual(explain(self._df, type="validate"), "true")

    def test_constant_folding(self) -> None:
        """The logical plan holds a constant expression's value."""
        logical = explain(
            self._df.select((F.lit(1) + F.lit(2)).alias("x")), type="logical"
        )
        self.assertIn("x := 3\n", logical)

    def test_axiom_settings(self) -> None:
        """Settings pick the last optimizer pass and the summary of the
        executable plan."""
        translated = explain(
            self._df, type="optimized", settings={"last_pass": "translate"}
        )
        self.assertNotIn("Estimate", translated)

        summary = explain(self._df, format="json", settings={"detail": "summary"})
        self.assertIn("fragments", json.loads(summary))

    def test_axiom_analyze(self) -> None:
        """EXPLAIN ANALYZE runs the query and prints the runtime statistics of
        each operator."""
        analyzed = explain(self._df, analyze=True)
        self.assertIn("Output:", analyzed)
        self.assertIn("Estimate:", analyzed)

        # VERBOSE adds the counters particular to each operator, a line each.
        verbose = explain(self._df, analyze=True, verbose=True)
        self.assertGreater(len(verbose.splitlines()), len(analyzed.splitlines()))

    def test_axiom_errors(self) -> None:
        """An option Axiom's EXPLAIN does not support fails, naming it."""
        cases: list[tuple[dict[str, Any], str]] = [
            ({"type": "graph"}, "EXPLAIN type is not supported: GRAPH"),
            ({"format": "yaml"}, "Unknown EXPLAIN format: YAML"),
            ({"verbose": True}, "EXPLAIN VERBOSE must be used with ANALYZE"),
            (
                {"analyze": True, "type": "logical"},
                "EXPLAIN ANALYZE must be TYPE EXECUTABLE in FORMAT TEXT",
            ),
            (
                {"analyze": True, "format": "graphviz"},
                "EXPLAIN ANALYZE must be TYPE EXECUTABLE in FORMAT TEXT",
            ),
            ({"type": "plan"}, "Unknown EXPLAIN type: PLAN"),
            ({"format": "json"}, "Unsupported EXPLAIN format: JSON"),
            ({"settings": {"x": "y"}}, "Unrecognized EXPLAIN setting"),
        ]
        for kwargs, message in cases:
            with self.subTest(**kwargs):
                with self.assertRaisesRegex(SparkConnectGrpcException, message):
                    explain(self._df, **kwargs)


class ExplainWriteTest(CollagenTest):
    def options(self) -> dict[str, str | int]:
        return {"catalog": "local-hive", "schema": "default"}

    def test_explain_writes(self) -> None:
        """Each write in the block runs, commits and yields its EXPLAIN ANALYZE
        text, with the counters particular to each operator under VERBOSE.
        Without ANALYZE, a write yields its plan and does not run. Other
        commands run unchanged, writes after the block are not explained,
        and a block cannot open while another is open on the session."""
        df = self._spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])

        def name() -> str:
            return f"t_{uuid.uuid4().hex[:8]}"

        tables = [name(), name()]
        with explain_writes(self._spark) as reports:
            df.writeTo(tables[0]).create()
            df.write.saveAsTable(tables[1])
            self.assertIn("Fragment", explain(df))
        df.writeTo(name()).create()

        self.assertEqual(len(reports), 2)
        for report in reports:
            self.assertIn("TableWrite", report)
            self.assertIn("Output: 2 rows", report)
        for table in tables:
            self.assertEqual(self._spark.read.table(table).count(), 2)

        # VERBOSE adds the counters particular to each operator.
        with explain_writes(self._spark, verbose=True) as verbose_reports:
            df.writeTo(name()).create()
        self.assertGreater(
            len(verbose_reports[0].splitlines()), len(reports[0].splitlines())
        )

        # Without ANALYZE, a write is explained with the given options and does
        # not run.
        planned = name()
        with explain_writes(
            self._spark, type="optimized", analyze=False
        ) as planned_reports:
            df.writeTo(planned).create()
        self.assertEqual(len(planned_reports), 1)
        self.assertIn("TableWrite", planned_reports[0])
        self.assertIn("Estimate", planned_reports[0])
        with self.assertRaises(SparkConnectGrpcException):
            self._spark.read.table(planned).count()

        # A second block on the session fails while one is open, and leaves the
        # open one in place.
        with explain_writes(self._spark) as open_reports:
            with self.assertRaisesRegex(
                RuntimeError, "explain_writes is already open on this session"
            ):
                with explain_writes(self._spark):
                    pass
            df.writeTo(name()).create()
        df.writeTo(name()).create()
        self.assertEqual(len(open_reports), 1)

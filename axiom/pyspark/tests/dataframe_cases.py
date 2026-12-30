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

"""Runs DataFrame case files against Collagen and against local Spark. See
README.md for how to write a case file."""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import importlib
import inspect
import io
import os
import pkgutil
import sys
import tempfile
import unittest
import warnings
from types import ModuleType
from typing import Any, TypeGuard

from pyspark.sql import DataFrame, functions, Row, SparkSession, Window
from pyspark.sql.connect import functions as connect_functions
from pyspark.sql.connect.session import SparkSession as ConnectSparkSession
from pyspark.sql.connect.window import Window as ConnectWindow

from . import cases as case_files
from .collagen_test_base import TIME_ZONE


# A classic or a Spark Connect session.
Session = SparkSession | ConnectSparkSession


def case(df: DataFrame | None) -> None:
    """Marks a case in cases(): a DataFrame, or a write, which returns None.
    The runner reads it from the source."""


@dataclasses.dataclass
class ShowOptions:
    num_rows: int = 20
    truncate: int = 20
    vertical: bool = False


@dataclasses.dataclass
class Annotations:
    error: str | None = None
    ordered: bool = False
    # '# ignore-column-names': compare the column types and rows, not the names.
    ignore_column_names: bool = False
    # '# count': compare the number of rows with Spark's, not the rows.
    count: bool = False
    # The number of rows '# count N' expects of Collagen, instead of Spark's.
    num_rows: int | None = None
    gap: str | None = None
    # The error message '# gap: GF<n> <message>' expects of Collagen.
    gap_error: str | None = None
    show: ShowOptions | None = None


@dataclasses.dataclass
class Outcome:
    """The result of one case in one session: columns and rows, or an error."""

    columns: list[tuple[str, str]] = dataclasses.field(default_factory=list)
    rows: list[Any] = dataclasses.field(default_factory=list)
    error: str | None = None


@dataclasses.dataclass
class Case:
    line: int
    annotations: Annotations
    collagen: Outcome
    # None if the file does not compare with Spark.
    spark: Outcome | None


def _is_case_call(node: ast.AST) -> TypeGuard[ast.Call]:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "case"
    )


def _is_case(statement: ast.stmt) -> bool:
    return isinstance(statement, ast.Expr) and _is_case_call(statement.value)


def _cases_function(tree: ast.Module, file: str) -> ast.FunctionDef:
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "cases":
            for statement in node.body:
                if _is_case(statement):
                    continue
                for inner in ast.walk(statement):
                    if _is_case_call(inner):
                        raise ValueError(
                            f"{file}:{inner.lineno}: case() must be its own "
                            "statement in the body of cases()"
                        )
            return node
    raise ValueError(f"{file}: missing cases()")


def _annotations(lines: list[str], line: int, file: str) -> Annotations:
    annotations = Annotations()
    index = line - 2
    while index >= 0 and lines[index].strip().startswith("#"):
        text = lines[index].strip().lstrip("#").strip()
        if text.startswith("error:"):
            annotations.error = text[len("error:") :].strip()
        elif text == "ordered":
            annotations.ordered = True
        elif text == "ignore-column-names":
            annotations.ignore_column_names = True
        elif text == "count" or text.startswith("count "):
            annotations.count = True
            if text != "count":
                annotations.num_rows = int(text[len("count ") :])
        elif text.startswith("gap:"):
            gap, _, message = text[len("gap:") :].strip().partition(" ")
            annotations.gap = gap
            annotations.gap_error = message.strip() or None
        elif text == "show" or text.startswith("show "):
            annotations.show = _show_options(text.split()[1:])
        index -= 1
    return annotations


def _show_options(words: list[str]) -> ShowOptions:
    options = ShowOptions()
    for word in words:
        if word == "vertical":
            options.vertical = True
        elif word.startswith("truncate="):
            options.truncate = int(word[len("truncate=") :])
        else:
            options.num_rows = int(word)
    return options


def _show_string(df: Any, show: ShowOptions) -> str:
    # The text DataFrame.show() prints. A Spark Connect DataFrame computes it
    # in _show_string; a classic one asks the JVM.
    if hasattr(df, "_show_string"):
        return df._show_string(show.num_rows, show.truncate, show.vertical)
    return df._jdf.showString(show.num_rows, show.truncate, show.vertical)


def print_schema(df: Any) -> str:
    """Returns the text df.printSchema() prints."""
    with contextlib.redirect_stdout(io.StringIO()) as out:
        df.printSchema()
    return out.getvalue()


def _to_python(value: Any) -> Any:
    if isinstance(value, Row):
        return tuple(_to_python(v) for v in value)
    if isinstance(value, list):
        return [_to_python(v) for v in value]
    if isinstance(value, dict):
        return {k: _to_python(v) for k, v in value.items()}
    return value


def evaluate(
    expression: ast.expr,
    namespace: dict[str, Any],
    file: str,
    show: ShowOptions | None,
) -> Outcome:
    """Evaluates 'expression', which yields a DataFrame, and collects it, or
    with 'show' returns the text DataFrame.show() prints as the only row. A
    write yields None; its outcome has no columns or rows."""
    try:
        df = eval(compile(ast.Expression(expression), file, "eval"), namespace)
        if df is None:
            return Outcome()
        if show is not None:
            return Outcome(
                columns=[("show_string", "string")], rows=[(_show_string(df, show),)]
            )
        columns = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        rows = [_to_python(row) for row in df.collect()]
        return Outcome(columns=columns, rows=rows)
    except Exception as e:
        return Outcome(error=str(e))


def comparable_rows(outcome: Outcome, ordered: bool) -> list[Any]:
    return outcome.rows if ordered else sorted(outcome.rows, key=repr)


def matches(first: Outcome, second: Outcome, ordered: bool) -> bool:
    """Whether both outcomes succeeded with the same columns and rows."""
    return (
        first.error is None
        and second.error is None
        and first.columns == second.columns
        and comparable_rows(first, ordered) == comparable_rows(second, ordered)
    )


def make_namespace(module: ModuleType, spark: Session) -> dict[str, Any]:
    """Returns the names an expression in 'module' sees with 'spark': the
    module's globals, the tables its setup() returns, 'spark', 'F' and
    'Window'."""
    namespace = {**vars(module), **module.setup(spark), "spark": spark}
    # A classic and a Spark Connect session each need columns of their own
    # kind, so 'F' and 'Window' refer to those of the session's kind.
    is_connect = isinstance(spark, ConnectSparkSession)
    namespace["F"] = connect_functions if is_connect else functions
    namespace["Window"] = ConnectWindow if is_connect else Window
    return namespace


_local_spark: SparkSession | None = None


def get_local_spark() -> SparkSession:
    """Returns a local Spark session, created on first use."""
    global _local_spark
    if _local_spark is None:
        # Spark's Python workers must run the same interpreter, with the same
        # modules, as this process.
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYTHONPATH"] = os.pathsep.join(sys.path)
        _local_spark = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.warehouse.dir", tempfile.mkdtemp())
            .config("spark.sql.session.timeZone", TIME_ZONE)
            .getOrCreate()
        )
    return _local_spark


def stop_local_spark() -> None:
    if _local_spark is not None:
        _local_spark.stop()


def _run(
    module: ModuleType,
    function: ast.FunctionDef,
    spark: Session,
    file: str,
    annotations: dict[int, Annotations],
) -> dict[int, Outcome]:
    namespace = make_namespace(module, spark)
    outcomes = {}
    for statement in function.body:
        if _is_case(statement):
            assert isinstance(statement, ast.Expr)
            call = statement.value
            assert isinstance(call, ast.Call)
            outcomes[statement.lineno] = evaluate(
                call.args[0], namespace, file, annotations[statement.lineno].show
            )
        else:
            exec(
                compile(ast.Module(body=[statement], type_ignores=[]), file, "exec"),
                namespace,
            )
    return outcomes


def catalog(module: ModuleType) -> tuple[str, str]:
    """Returns the catalog and schema the cases in 'module' read from."""
    return (getattr(module, "CATALOG", "test"), getattr(module, "SCHEMA", "default"))


def compares_with_spark(module: ModuleType) -> bool:
    return getattr(module, "COMPARE_WITH_SPARK", True)


def run_cases(
    module: ModuleType, collagen: Session, spark: Session | None
) -> list[Case]:
    """Runs the cases in 'module' with Collagen, and with 'spark' unless it is
    None."""
    source = inspect.getsource(module)
    file = inspect.getsourcefile(module) or module.__name__
    lines = source.splitlines()
    function = _cases_function(ast.parse(source), file)
    annotations = {
        statement.lineno: _annotations(lines, statement.lineno, file)
        for statement in function.body
        if _is_case(statement)
    }

    collagen_outcomes = _run(module, function, collagen, file, annotations)
    spark_outcomes = None
    if spark:
        # A classic session's collect() leaves its socket to the JVM for the
        # garbage collector, and unittest reports each one as a ResourceWarning.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ResourceWarning)
            spark_outcomes = _run(module, function, spark, file, annotations)
    return [
        Case(
            line=line,
            annotations=annotations[line],
            collagen=collagen_outcomes[line],
            spark=spark_outcomes[line] if spark_outcomes else None,
        )
        for line in sorted(collagen_outcomes)
    ]


def case_file_names() -> list[str]:
    return [info.name for info in pkgutil.iter_modules(case_files.__path__)]


def case_file(name: str) -> ModuleType:
    return importlib.import_module(f"{case_files.__name__}.{name}")


def _check_gap(
    test: unittest.TestCase,
    gap: str,
    error: str | None,
    collagen: Outcome,
    spark: Outcome | None,
    ordered: bool,
) -> None:
    """Checks that Collagen still shows the kind of gap Gaps.md records: a GF
    gap fails where Spark runs, a GC gap returns a different answer. Without
    'spark', from a file that does not compare with Spark, only a GF gap can be
    checked."""
    if gap.startswith("GF"):
        test.assertIsNotNone(
            collagen.error,
            f"{gap} records a failure, but Collagen ran: if it matches Spark, "
            "remove the '# gap' annotation and the entry in Gaps.md",
        )
        if error is not None:
            test.assertIn(error, collagen.error or "")
        return

    assert spark is not None, f"A case not compared with Spark cannot check {gap}"
    test.assertIsNone(
        collagen.error, f"{gap} records a different answer, but Collagen failed"
    )
    test.assertFalse(
        matches(collagen, spark, ordered),
        f"{gap} is fixed: remove the '# gap' annotation and the entry in "
        "axiom/spark_connect/docs/Gaps.md",
    )


def check(test: unittest.TestCase, case: Case) -> None:
    annotations = case.annotations
    collagen = case.collagen
    spark = case.spark

    if annotations.error is not None:
        assert collagen.error is not None, "Collagen did not fail"
        test.assertIn(annotations.error, collagen.error)
        if spark is not None:
            test.assertIsNotNone(
                spark.error,
                "Spark ran: a query Spark runs and Collagen fails is a gap, "
                "annotated with '# gap'",
            )
        return

    if annotations.count:
        test.assertIsNone(collagen.error, f"Collagen failed: {collagen.error}")
        if annotations.num_rows is not None:
            test.assertEqual(len(collagen.rows), annotations.num_rows)
            return
        assert spark is not None, "A case not compared with Spark needs '# count N'"
        test.assertIsNone(spark.error, f"Spark failed: {spark.error}")
        test.assertEqual(len(collagen.rows), len(spark.rows))
        return

    if annotations.gap is not None:
        if spark is not None:
            test.assertIsNone(spark.error, f"Spark failed: {spark.error}")
        _check_gap(
            test,
            annotations.gap,
            annotations.gap_error,
            collagen,
            spark,
            annotations.ordered,
        )
        return

    assert spark is not None, "A case not compared with Spark needs '# count N'"
    test.assertIsNone(spark.error, f"Spark failed: {spark.error}")

    test.assertIsNone(collagen.error, f"Collagen failed: {collagen.error}")
    if annotations.ignore_column_names:
        test.assertEqual(
            [column_type for _, column_type in collagen.columns],
            [column_type for _, column_type in spark.columns],
        )
    else:
        test.assertEqual(collagen.columns, spark.columns)
    test.assertEqual(
        comparable_rows(collagen, annotations.ordered),
        comparable_rows(spark, annotations.ordered),
    )

/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;

// Computing an expression below a node that holds the columns it passes
// through: a Window or Sort buffers its rows, and an Unnest or a GroupId holds
// its input batch. A narrowing expression is computed below such a node so that
// it carries the narrow value instead of the wide columns it reads. Inference
// and PythonCall, which hold their input batches while their calls run, are
// covered in their own suites.
class ProjectionPushdownTest : public test::QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable(
        "t",
        ROW(
            {{"id", BIGINT()},
             {"v", BIGINT()},
             {"s", VARCHAR()},
             {"m", MAP(VARCHAR(), BIGINT())},
             {"mv", MAP(VARCHAR(), VARCHAR())},
             {"ma", MAP(VARCHAR(), ARRAY(BIGINT()))},
             {"a", ARRAY(BIGINT())}}));
    testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
    testConnector_->addTable(
        "v", ROW({{"x", BIGINT()}, {"n", MAP(VARCHAR(), BIGINT())}}));
    testConnector_->addTable(
        "w", ROW({{"y", BIGINT()}, {"o", MAP(VARCHAR(), BIGINT())}}));
  }

  core::PlanNodePtr plan(std::string_view sql) {
    return toSingleNodePlan(parseSelect(sql));
  }
};

// Every consumer starts its expressions down: each one's expression moves
// below the Window under it and is computed there, so the Window carries a
// BIGINT instead of the map.
TEST_F(ProjectionPushdownTest, consumers) {
  constexpr std::string_view kWindow =
      "(SELECT id, m, ma, row_number() OVER (ORDER BY id) AS r FROM t)";
  const auto window = [](const std::string& p) {
    return matchScan("t")
        .project({"id", p + " AS p"})
        .window({"row_number() OVER (ORDER BY id) AS r"})
        .project({"p", "r"});
  };

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT m['k'] + 1, r FROM {}", kWindow)),
      window("m['k'] + 1").build());

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT m['k'], max(r) FROM {} GROUP BY 1", kWindow)),
      window("m['k']").singleAggregation({"p"}, {"max(r)"}).build());

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT sum(m['k']), max(r) FROM {}", kWindow)),
      window("m['k']").singleAggregation({}, {"sum(p)", "max(r)"}).build());

  AXIOM_ASSERT_PLAN(
      plan(
          fmt::format(
              "SELECT r, rank() OVER (PARTITION BY m['k'] ORDER BY r) "
              "FROM {}",
              kWindow)),
      window("m['k']")
          .window({"rank() OVER (PARTITION BY p ORDER BY r) AS rk"})
          .project({"r", "rk"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          fmt::format("SELECT sum(m['k']) OVER (ORDER BY r) FROM {}", kWindow)),
      window("m['k']")
          .window({"sum(p) OVER (ORDER BY r) AS s"})
          .project({"s"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT r FROM {} ORDER BY m['k']", kWindow)),
      window("m['k']").orderBy({"p ASC NULLS LAST"}).project({"r"}).build());

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT r FROM {} ORDER BY m['k'] LIMIT 5", kWindow)),
      window("m['k']").topN(5, {"p ASC NULLS LAST"}).project({"r"}).build());

  AXIOM_ASSERT_PLAN(
      plan(
          fmt::format(
              "SELECT r, e FROM {} CROSS JOIN UNNEST(ma['k']) AS u(e)",
              kWindow)),
      window("ma['k']").unnest({"r"}, {"p AS e"}).build());

  AXIOM_ASSERT_PLAN(
      plan(
          fmt::format(
              "SELECT w.r FROM {} w JOIN u ON w.m['k'] = u.x", kWindow)),
      window("m['k']")
          .hashJoinInner(matchScan("u"), {.keys = {{"p = x"}}})
          .build());
}

// A Sort, an Unnest and a GroupId each hold what they pass through, so the
// expression is computed below each of them.
TEST_F(ProjectionPushdownTest, holdingNodes) {
  AXIOM_ASSERT_PLAN(
      plan("SELECT m['k'] FROM t ORDER BY id"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .orderBy({"id ASC NULLS LAST"})
          .project({"p"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan("SELECT m['k'], e FROM t CROSS JOIN UNNEST(a) AS u(e)"),
      matchScan("t")
          .project({"a", "m['k'] AS p"})
          .unnest({"p"}, {"a AS e"})
          .project({"p", "e"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT id, sum(m['k']) AS total "
          "FROM t "
          "GROUP BY ROLLUP(id)"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .groupId({{"id"}, {}}, {"p"}, "gid")
          .singleAggregation({"id", "gid"}, {"sum(p) AS total"})
          .project({"id", "total"})
          .build());
}

// An EnforceDistinct and a RowNumber stream their rows, so the expression
// stays with its consumer above them.
TEST_F(ProjectionPushdownTest, streamingNodes) {
  // A scalar subquery with a LIMIT asserts it returns one row per outer row
  // in an EnforceDistinct.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] + (SELECT u.x FROM u WHERE u.y = t.v LIMIT 2) "
          "FROM t"),
      matchScan("t")
          .assignUniqueId("rn")
          .hashJoinLeft(matchScan("u"), {.keys = {{"v = y"}}})
          .rowNumber({"rn"}, 2)
          .enforceDistinct({"rn"})
          .project({"m['k'] + x"})
          .build());

  // row_number() without ORDER BY becomes a RowNumber.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM (SELECT m, row_number() OVER () AS r FROM t)"),
      matchScan("t").rowNumber({}).project({"m['k']", "r"}).build());
}

// An expression over a UnionAll's outputs moves into each leg. When a Window
// in at least one leg stores its narrow value in place of the wide column,
// or a Window above the UnionAll does, the UnionAll passes the narrow value up
// from every leg.
TEST_F(ProjectionPushdownTest, unionAll) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "  UNION ALL "
          "  SELECT n, row_number() OVER (ORDER BY x) AS r FROM v)"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(matchScan("v")
                              .project({"x", "n['k'] AS q"})
                              .window({"row_number() OVER (ORDER BY x) AS s"})
                              .project({"s", "q"}))
          .project({"p", "r"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "  UNION ALL "
          "  SELECT n, x AS r FROM v)"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(matchScan("v").project({"x", "n['k']"}))
          .project({"p", "r"})
          .build());

  // A UnionAll whose other leg is empty is that one leg.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r, 1 AS s FROM t "
          "  UNION ALL "
          "  SELECT n, x, 2 FROM v) "
          "WHERE s = 1"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r"})
          .build());

  // Two expressions over the same column each get an output of their own.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], m['k'] + 1, r "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "  UNION ALL "
          "  SELECT n, row_number() OVER (ORDER BY x) AS r FROM v)"),
      matchScan("t")
          .project({"id", "m['k'] AS p", "m['k'] + 1 AS p1"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p", "p1"})
          .localPartition(matchScan("v")
                              .project({"x", "n['k'] AS q", "n['k'] + 1 AS q1"})
                              .window({"row_number() OVER (ORDER BY x) AS s"})
                              .project({"s", "q", "q1"}))
          .project({"p", "p1", "r"})
          .build());

  // A Project between the consumer and the UnionAll reads the narrow value
  // the UnionAll passes up.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r, z "
          "FROM ("
          "  SELECT m, r, rand() AS z "
          "  FROM ("
          "    SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "    UNION ALL "
          "    SELECT n, x FROM v))"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(matchScan("v").project({"x", "n['k']"}))
          .project({"p", "r", "rand() AS z"})
          .build());

  // A value a Window above the UnionAll stores in place of the map moves into
  // each leg. A Window in a leg stores it too.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], s "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY r) AS s "
          "  FROM ("
          "    SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "    UNION ALL "
          "    SELECT n, row_number() OVER (ORDER BY x) AS r FROM v))"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(matchScan("v")
                              .project({"x", "n['k'] AS q"})
                              .window({"row_number() OVER (ORDER BY x) AS r2"})
                              .project({"r2", "q"}))
          .window({"row_number() OVER (ORDER BY r) AS s"})
          .project({"p", "s"})
          .build());

  // A value that stops at a Project above the UnionAll, because it reads the
  // Project's non-deterministic output, is computed above that Project. Its
  // part that reads the map moves into each leg, and the UnionAll passes up
  // the narrow value a Window in a leg stores.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] + z, s "
          "FROM ("
          "  SELECT m, z, row_number() OVER (ORDER BY r) AS s "
          "  FROM ("
          "    SELECT m, r, rand() AS z "
          "    FROM ("
          "      SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "      UNION ALL "
          "      SELECT n, x FROM v)))"),
      matchScan("t")
          .project({"id", "cast(m['k'] AS DOUBLE) AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(
              matchScan("v").project({"x", "cast(n['k'] AS DOUBLE)"}))
          .project({"r", "rand() AS z", "p"})
          .project({"r", "z + p AS c"})
          .window({"row_number() OVER (ORDER BY r) AS s"})
          .project({"c", "s"})
          .build());

  // A value computed above the UnionAll, below a Window, moves into each leg.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r "
          "  FROM (SELECT id, m FROM t UNION ALL SELECT x, n FROM v))"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .localPartition(matchScan("v").project({"x", "n['k']"}))
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r"})
          .build());

  // A leg can feed two outputs from one column.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r, a "
          "FROM ("
          "  SELECT m, row_number() OVER (ORDER BY id) AS r, v AS a FROM t "
          "  UNION ALL "
          "  SELECT n, x, x FROM v)"),
      matchScan("t")
          .project({"id", "v", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "v AS a", "p"})
          .localPartition(matchScan("v")
                              .project({"x", "n['k'] AS q"})
                              .project({"x", "x", "q"}))
          .project({"p", "r", "a"})
          .build());

  // Two outputs a leg feeds from one column, each read through the same
  // expression, read one value the leg computes.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], m2['k'], r "
          "FROM ("
          "  SELECT m, m AS m2, row_number() OVER (ORDER BY id) AS r FROM t "
          "  UNION ALL "
          "  SELECT n, n, x FROM v)"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r"})
          .project({"r", "p AS p1", "p AS p2"})
          .localPartition(matchScan("v")
                              .project({"x", "n['k'] AS q"})
                              .project({"x", "q", "q"}))
          .project({"p1", "p2", "r"})
          .build());

  // A UnionAll in a leg of another, below a Project that keeps them apart,
  // passes the narrow value up to the outer one.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], s, z "
          "FROM ("
          "  SELECT m, z, row_number() OVER (ORDER BY r) AS s "
          "  FROM ("
          "    SELECT m, r, rand() AS z "
          "    FROM ("
          "      SELECT m, row_number() OVER (ORDER BY id) AS r FROM t "
          "      UNION ALL "
          "      SELECT n, x FROM v) "
          "    UNION ALL "
          "    SELECT o, y, DOUBLE '1' FROM w))"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"r", "p"})
          .localPartition(matchScan("v").project({"x", "n['k']"}))
          .project({"r", "rand() AS z", "p"})
          .localPartition(matchScan("w").project({"y", "1e0", "o['k']"}))
          .window({"row_number() OVER (ORDER BY r) AS s"})
          .project({"p", "s", "z"})
          .build());

  // When no leg stores the map, the expression stays above the UnionAll.
  AXIOM_ASSERT_PLAN(
      plan("SELECT m['k'] FROM (SELECT m FROM t UNION ALL SELECT n FROM v)"),
      matchScan("t")
          .localPartition(matchScan("v").project({"n"}))
          .project({"m['k']"})
          .build());
}

// An expression that reads what a node produces splits: the parts that read
// only the columns the node passes through move below it, and the rest is
// computed above it.
TEST_F(ProjectionPushdownTest, splits) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] + next_v "
          "FROM (SELECT m, lead(v) OVER (ORDER BY id) AS next_v FROM t)"),
      matchScan("t")
          .project({"id", "v", "m['k'] AS p"})
          .window({"lead(v) OVER (ORDER BY id) AS next_v"})
          .project({"next_v + p"})
          .build());

  // The sum reads the ordinality, so it is computed above the Unnest, which
  // repeats a BIGINT instead of the array; the Window above copies BIGINTs.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT sum(x), sum(next_n) FROM ("
          "  SELECT a[1] + n AS x, "
          "    lead(n) OVER (PARTITION BY id ORDER BY e) AS next_n "
          "  FROM t CROSS JOIN UNNEST(sequence(1, v)) WITH ORDINALITY AS u(e, n))"),
      matchScan("t")
          .project({"id", "a[1] AS p", "sequence(1, v) AS s"})
          .unnest({"id", "p"}, {"s AS e"}, "n")
          .project({"id", "e", "n", "n + p AS x"})
          .window({"lead(n) OVER (PARTITION BY id ORDER BY e) AS next_n"})
          .project({"x", "next_n"})
          .singleAggregation({}, {"sum(x)", "sum(next_n)"})
          .build());
}

// An expression is computed below a node that holds its columns only when
// that drops a wide column: one nothing else reads through the node.
TEST_F(ProjectionPushdownTest, dropsColumn) {
  // The consumer reads the map itself.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], m, r "
          "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"m['k']", "m", "r"})
          .build());

  // The consumer reads the map itself, so computing the lookup below would
  // drop only its key, and the Window would hold an element of the map, which
  // may be wider than the key.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT ma[s], ma, r "
          "FROM (SELECT ma, s, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"ma[s]", "ma", "r"})
          .build());

  // An expression that stays with its consumer reads the map.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], ARRAY[m], r "
          "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"m['k']", "ARRAY[m]", "r"})
          .build());

  // The expression splits at the upper Window, and its part that stays above
  // reads the map in a branch of the IF, so both Windows hold the map.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT IF(n2 > 0, m['k'], 0) + m['j'], r "
          "FROM ("
          "  SELECT m, r, lead(v) OVER (ORDER BY id) AS n2 "
          "  FROM (SELECT id, v, m, row_number() OVER (ORDER BY v) AS r FROM t))"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY v) AS r"})
          .window({"lead(v) OVER (ORDER BY id) AS n2"})
          .project({"IF(n2 > 0, m['k'], 0) + m['j']", "r"})
          .build());

  // The Window partitions by the string, so it holds it anyway.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT length(s), r "
          "FROM (SELECT s, row_number() OVER (PARTITION BY s ORDER BY id) AS r "
          "FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (PARTITION BY s ORDER BY id) AS r"})
          .project({"length(s)", "r"})
          .build());
}

// Only an expression no wider than what it reads moves: a fixed-width value,
// or a part of a column it reads, such as an element of a map. A rearranged or
// combined array, or a string cut from a string, may be as wide as its input.
TEST_F(ProjectionPushdownTest, narrowing) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT mv['k'], r "
          "FROM (SELECT mv, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .project({"id", "mv['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT concat(a, a), r "
          "FROM (SELECT a, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"concat(a, a)", "r"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT reverse(a), r "
          "FROM (SELECT a, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"reverse(a)", "r"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT lower(s), r "
          "FROM (SELECT s, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"lower(s)", "r"})
          .build());
}

// Expressions that stay above the Window: one that widens, a
// non-deterministic one, and an argument IF may skip, whose condition reads
// the Window's result.
TEST_F(ProjectionPushdownTest, stays) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT sequence(1, v), rand() * v, IF(r > 1, m['k'], 0), r "
          "FROM (SELECT v, m, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"v", "m", "r", "rand() * cast(v AS DOUBLE) AS x"})
          .project({"sequence(1, v)", "x", "IF(r > 1, m['k'], 0)", "r"})
          .build());
}

// An expression computed below the Window stops at the first node below it
// that drops or multiplies rows, and is computed directly above that node.
TEST_F(ProjectionPushdownTest, stops) {
  const auto overWindow = [](const std::string& input) {
    return fmt::format(
        "SELECT m['k'], r "
        "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM {})",
        input);
  };
  const auto window = [](core::PlanMatcherBuilder input) {
    return input.project({"id", "m['k'] AS p"})
        .window({"row_number() OVER (ORDER BY id) AS r"})
        .project({"p", "r"});
  };

  AXIOM_ASSERT_PLAN(
      plan(overWindow("(SELECT t.id, t.m FROM t JOIN u ON t.id = u.x)")),
      window(
          matchScan("t").hashJoinInner(matchScan("u"), {.keys = {{"id = x"}}}))
          .build());

  AXIOM_ASSERT_PLAN(
      plan(overWindow("(SELECT id, arbitrary(m) AS m FROM t GROUP BY id)")),
      window(matchScan("t").singleAggregation({"id"}, {"arbitrary(m) AS m"}))
          .build());

  AXIOM_ASSERT_PLAN(
      plan(overWindow("(SELECT id, m FROM t LIMIT 10)")),
      window(matchScan("t").finalLimit(0, 10)).build());

  AXIOM_ASSERT_PLAN(
      plan(overWindow("(SELECT id, m FROM t WHERE rand() < 0.5)")),
      window(matchScan("t").filter("rand() < 0.5e0")).build());

  // An expression that reads a non-deterministic output stops at the Project
  // that computes it and is computed directly above it. The Window stores its
  // value, and not the map its part reads.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] + z, r "
          "FROM ("
          "  SELECT m, z, row_number() OVER (ORDER BY id) AS r "
          "  FROM (SELECT id, m, rand() AS z FROM t))"),
      matchScan("t")
          .project({"id", "m", "rand() AS z"})
          .project({"id", "z + cast(m['k'] AS DOUBLE) AS c"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"c", "r"})
          .build());

  // An ordered ranking bounded by a limit becomes a TopNRowNumber, which keeps
  // only the top rows of each partition.
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] "
          "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t) "
          "WHERE r <= 3"),
      matchScan("t")
          .topNRowNumber({}, {"id"}, 3, /*rankColumn=*/false)
          .project({"m['k']"})
          .build());
}

// A conjunct that stops at the Window keeps the consumer's expression above
// it: below, the expression would run on rows the conjunct's Filter drops.
// The conjunct's own part moves below the Window, since the Filter evaluates
// it on every row it receives. A conjunct that moves below the Window lets the
// expression move below it too.
TEST_F(ProjectionPushdownTest, conjuncts) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'] "
          "FROM (SELECT m, lead(v) OVER (ORDER BY id) AS next_v FROM t) "
          "WHERE next_v > 0"),
      matchScan("t")
          .window({"lead(v) OVER (ORDER BY id) AS next_v"})
          .filter("next_v > 0")
          .project({"m['k']"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT next_v "
          "FROM (SELECT m, lead(v) OVER (ORDER BY id) AS next_v FROM t) "
          "WHERE m['k'] + next_v > 0"),
      matchScan("t")
          .project({"id", "v", "m['k'] AS p"})
          .window({"lead(v) OVER (ORDER BY id) AS next_v"})
          .filter("next_v + p > 0")
          .project({"next_v"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM (SELECT v, m, row_number() OVER (PARTITION BY v ORDER BY id) AS r "
          "FROM t) "
          "WHERE v > 0"),
      matchScan("t")
          .filter("v > 0")
          .project({"id", "v", "m['k'] AS p"})
          .window({"row_number() OVER (PARTITION BY v ORDER BY id) AS r"})
          .project({"p", "r"})
          .build());
}

// An expression over a Project's deterministic outputs moves below the
// Project with each output replaced by the expression that computes it. Here
// it moves below the Project that computes rand() and splits at the Window
// below; the Project passes up the column computed under the Window. A
// conjunct that reads the rand() output stops at the Project, and the
// expression stops with it.
TEST_F(ProjectionPushdownTest, throughProject) {
  constexpr std::string_view kProject =
      "(SELECT m, next_v, rand() AS z "
      "FROM (SELECT m, lead(v) OVER (ORDER BY id) AS next_v FROM t))";

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT m['k'] + next_v, z FROM {}", kProject)),
      matchScan("t")
          .project({"id", "v", "m['k'] AS p"})
          .window({"lead(v) OVER (ORDER BY id) AS next_v"})
          .project({"next_v", "rand() AS z", "p"})
          .project({"next_v + p", "z"})
          .build());

  AXIOM_ASSERT_PLAN(
      plan(fmt::format("SELECT m['k'] + next_v FROM {} WHERE z < 2", kProject)),
      matchScan("t")
          .window({"lead(v) OVER (ORDER BY id) AS next_v"})
          .project({"m", "next_v", "rand() AS z"})
          .filter("z < 2e0")
          .project({"next_v + m['k']"})
          .build());
}

// An expression computed below a node that holds its columns continues
// below the nodes under it that hold theirs.
TEST_F(ProjectionPushdownTest, stackedHoldingNodes) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], r "
          "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t) "
          "ORDER BY r"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r"})
          .orderBy({"r ASC NULLS LAST"})
          .project({"p", "r"})
          .build());
}

// Two consumers of the same expression share one column.
TEST_F(ProjectionPushdownTest, sharedColumn) {
  AXIOM_ASSERT_PLAN(
      plan(
          "SELECT m['k'], m['k'] + r "
          "FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)"),
      matchScan("t")
          .project({"id", "m['k'] AS p"})
          .window({"row_number() OVER (ORDER BY id) AS r"})
          .project({"p", "r + p"})
          .build());
}

// On several workers, the expression is computed below the Window's shuffle,
// which carries its BIGINT instead of the map.
TEST_F(ProjectionPushdownTest, belowExchange) {
  constexpr std::string_view kQuery =
      "SELECT m['k'] + 1, r "
      "FROM (SELECT m, row_number() OVER (PARTITION BY v ORDER BY id) AS r "
      "FROM t)";

  auto logicalPlan = parseSelect(kQuery);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"id", "v", "m['k'] + 1 AS p"})
          .window({"row_number() OVER (PARTITION BY v ORDER BY id) AS r"})
          .project({"p", "r"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .project({"id", "v", "m['k'] + 1 AS p"})
          .shuffle({"v"})
          .localPartition({"v"})
          .window({"row_number() OVER (PARTITION BY v ORDER BY id) AS r"})
          .project({"p", "r"})
          .gather()
          .build());
}

} // namespace
} // namespace facebook::axiom::optimizer

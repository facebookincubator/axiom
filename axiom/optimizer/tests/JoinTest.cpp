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

#include <unordered_map>

#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class JoinTest : public test::QueryTestBase,
                 public ::testing::WithParamInterface<bool> {
 protected:
  // Adds an all-BIGINT table whose columns each have `numRows` distinct values,
  // except those named in `numDistinct`.
  void addTableWithStats(
      const std::string& name,
      const std::vector<std::string>& columns,
      int64_t numRows,
      const std::unordered_map<std::string, int64_t>& numDistinct = {}) {
    std::unordered_map<std::string, connector::ColumnStatistics> stats;
    for (const auto& column : columns) {
      const auto it = numDistinct.find(column);
      stats[column] = {
          .numDistinct = it != numDistinct.end() ? it->second : numRows};
    }
    testConnector_->addTable(name, ROW(columns, BIGINT()))
        ->setStats(numRows, stats);
  }

  using test::QueryTestBase::toSingleNodePlan;

  velox::core::PlanNodePtr toSingleNodePlan(std::string_view sql) {
    return QueryTestBase::toSingleNodePlan(parseSelect(sql));
  }

  MultiFragmentPlanPtr toDistributedPlan(std::string_view sql) {
    return planVelox(parseSelect(sql)).plan;
  }

  void SetUp() override {
    test::QueryTestBase::SetUp();
    useV2_ = GetParam();
  }
};

// A derived join must preserve every equality class for its relation pair,
// including classes not covered by a written edge on that pair.
TEST_P(JoinTest, derivedCompositeEdgePreservesAllEqualities) {
  addTableWithStats("t", {"a", "b"}, 100);
  addTableWithStats("u", {"x", "y"}, 1'000'000);
  testConnector_->addTable("v", ROW({"k", "l", "m"}, BIGINT()))
      ->setStats(
          10,
          {
              {"k", {.numDistinct = 10}},
              {"l", {.numDistinct = 10}},
          });

  // The two small tables join using all applicable equality keys, then serve
  // as the build side when joining the million-row u.
  {
    const auto query =
        "SELECT v.m "
        "FROM u "
        "JOIN t ON u.x = t.a AND u.y = t.b "
        "JOIN v ON u.x = v.k AND u.y = v.l";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(parseSelect(query));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .hashJoinInner(
                matchScan("t").hashJoinInner(
                    matchScan("v"), {.keys = {{"a = k", "b = l"}}}),
                {.keys = {{"x = a", "y = b"}}})
            .build());

    optimizerOptions_.broadcastSizeLimit = 1;
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .shuffle({"x", "y"})
            .hashJoinInner(
                matchScan("t")
                    .shuffle({"a", "b"})
                    .hashJoinInner(
                        matchScan("v").shuffle({"k", "l"}),
                        {.keys = {{"a = k", "b = l"}}}),
                {.keys = {{"x = a", "y = b"}}})
            .gather()
            .build());
  }

  {
    const auto query =
        "SELECT v.m "
        "FROM u "
        "JOIN t ON u.x = t.a "
        "JOIN v ON u.x = v.k AND t.b = v.l";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(parseSelect(query));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .hashJoinInner(
                matchScan("t").hashJoinInner(
                    matchScan("v"), {.keys = {{"b = l", "a = k"}}}),
                {.keys = {{"x = a"}}})
            .build());

    optimizerOptions_.broadcastSizeLimit = 1;
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .shuffle({"x"})
            .hashJoinInner(
                matchScan("t")
                    .shuffle({"b", "a"})
                    .hashJoinInner(
                        matchScan("v").shuffle({"l", "k"}),
                        {.keys = {{"b = l", "a = k"}}})
                    .shuffle({"a"}),
                {.keys = {{"x = a"}}})
            .gather()
            .build());
  }
}

// A join key that equates a column with an expression is applied, even where
// another join equates the columns it reads.
TEST_P(JoinTest, expressionJoinKey) {
  addTableWithStats("t", {"a", "b", "c"}, 10'000);
  addTableWithStats("u", {"x", "y"}, 200);

  const auto query =
      "SELECT t1.a "
      "FROM t t1 "
      "JOIN u ON u.x + 1 = t1.a AND u.y = t1.b "
      "LEFT JOIN t t2 ON t1.a = t2.a AND t1.b = t2.b "
      "WHERE t2.c <> 4";
  SCOPED_TRACE(query);

  const auto matcher =
      matchScan("t")
          .aliases({"t1_a", "t1_b"})
          .hashJoinInner(
              matchScan("t")
                  .aliases({"t2_a", "t2_b", "t2_c"})
                  .filter("t2_c <> 4")
                  .project({"t2_a", "t2_b"})
                  .hashJoinInner(
                      matchScan("u")
                          .aliases({"x", "y"})
                          .project({"y", "x + 1 as u_key"}),
                      {.keys = {{"t2_a = u_key", "t2_b = y"}}}),
              {.keys = {{"t1_a = t2_a", "t1_b = t2_b"}}})
          .build();

  AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
}

// IS NOT DISTINCT FROM between the inputs, in ON or in WHERE, keys a hash join
// on which NULL keys match. Next to an equality, the equality is the key and
// IS NOT DISTINCT FROM is the join's filter.
TEST_P(JoinTest, notDistinctFromKey) {
  addTableWithStats("t", {"t_k", "t_x"}, 10'000);
  addTableWithStats("u", {"u_k", "u_x"}, 200);

  for (const auto* query : {
           "SELECT count(*) FROM t JOIN u ON t_k IS NOT DISTINCT FROM u_k",
           "SELECT count(*) FROM t, u WHERE t_k IS NOT DISTINCT FROM u_k",
       }) {
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinInner(
                matchScan("u"), {.nullAsValue = true, .keys = {{"t_k = u_k"}}})
            .singleAggregation({}, {"count(*)"})
            .build());
  }

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t "
          "JOIN u ON t_k = u_k AND t_x IS NOT DISTINCT FROM u_x"),
      matchScan("t")
          .hashJoinInner(
              matchScan("u"),
              {.nullAsValue = false,
               .keys = {{"t_k = u_k"}},
               .filter = "not(distinct_from(t_x, u_x))"})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// Semi and anti joins emit only requested columns from the preserved input.
TEST_P(JoinTest, semiAntiJoinOutput) {
  addTableWithStats("t", {"t_k", "value"}, 10'000);
  addTableWithStats("u", {"u_k", "value"}, 100);

  {
    auto query = "SELECT t.value FROM t WHERE t_k IN (SELECT u_k FROM u)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeftSemiFilter(
                matchScan("u"),
                {.keys = {{"t_k = u_k"}}, .outputColumnNames = {{"value"}}})
            .build());
  }

  {
    auto query =
        "SELECT u.value FROM u "
        "WHERE NOT EXISTS (SELECT 1 FROM t WHERE t_k = u_k)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinRightSemiProject(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .aliases({"value", "matched"})
            .filter("NOT matched")
            .project({"value"})
            .build());
  }

  // Columns retained for filters precede the semi-project mark.
  {
    testConnector_->addTable("z", ROW("k", INTEGER()))
        ->setStats(10'000, {{"k", {.numDistinct = 3}}});

    const auto query =
        "SELECT 1 "
        "FROM (VALUES (1, 1, 3), (4, 5, 6)) AS x(k, a, c) "
        "JOIN z ON x.k = z.k "
        "WHERE (a = 1 OR x.k = 2) "
        "   AND (c IN (SELECT k FROM (VALUES 1, 2) AS _(k)) OR c = 3)";
    SCOPED_TRACE(query);

    auto semiProject = matchValues()
                           .aliases({"y_k"})
                           .hashJoinRightSemiProject(
                               matchValues()
                                   .aliases({"x_k", "a", "c"})
                                   .filter("a = 1 OR x_k = 2"),
                               {.nullAware = true, .keys = {{"y_k = c"}}})
                           .aliases({"x_k", "c", "matched"});
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("z")
            .aliases({"z_k"})
            .filter("z_k IN (1, 4)")
            .hashJoinInner(std::move(semiProject), {.keys = {{"z_k = x_k"}}})
            .aliases({"c", "matched"})
            .filter("matched OR c = 3")
            .project({"1"})
            .build());
  }
}

// Joins on the same computed key compute it once and read its column above.
TEST_P(JoinTest, repeatedJoinKey) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000);
  addTableWithStats("v", {"k", "x"}, 10'000);

  // The join on a composite key that includes the computed key reuses the
  // shuffle on the computed key.
  const auto leftPlan = parseSelect(
      "SELECT t_k, u_k, k "
      "FROM t "
      "LEFT JOIN v ON t_k + 1 = k AND t_x = x "
      "LEFT JOIN u ON t_k + 1 = u_k");
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(leftPlan),
      matchScan("u")
          .hashJoinRight(
              matchScan("v").hashJoinRight(
                  matchScan("t").project({"t_k", "t_x", "t_k + 1 as k1"}),
                  {.keys = {{"k = k1", "x = t_x"}}}),
              {.keys = {{"u_k = k1"}}})
          .project({"t_k", "u_k", "k"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(leftPlan).plan,
      matchScan("v")
          .shuffle({"k"})
          .hashJoinRight(
              matchScan("u").shuffle({"u_k"}).hashJoinRight(
                  matchScan("t")
                      .project({"t_k", "t_x", "t_k + 1 as k1"})
                      .shuffle({"k1"}),
                  {.keys = {{"u_k = k1"}}}),
              {.keys = {{"k = k1", "x = t_x"}}})
          .project({"t_k", "u_k", "k"})
          .gather()
          .build());

  // Above both inner joins, one column holds the key, 'u_k' and 'k'.
  const auto innerPlan = parseSelect(
      "SELECT t_k, u_k, k "
      "FROM t "
      "JOIN v ON t_k + 1 = k "
      "JOIN u ON t_k + 1 = u_k");
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(innerPlan),
      matchScan("v")
          .hashJoinInner(
              matchScan("u").hashJoinInner(
                  matchScan("t").project({"t_k", "t_k + 1 as k1"}),
                  {.keys = {{"u_k = k1"}}}),
              {.keys = {{"k = u_k"}}})
          .project({"t_k", "k as u_k", "k"})
          .build());

  // Above the join that equates the computed key with a column, the next join
  // reads that column and the key is dropped.
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT t_x, k "
          "FROM t "
          "JOIN u ON t_k + 1 = u_k "
          "JOIN v ON t_k + 1 = k"),
      matchScan("u")
          .hashJoinInner(
              matchScan("v").hashJoinInner(
                  matchScan("t").project({"t_x", "t_k + 1 as k1"}),
                  {.keys = {{"k = k1"}}, .outputColumnNames = {{"k", "t_x"}}}),
              {.keys = {{"u_k = k"}}, .outputColumnNames = {{"t_x", "k"}}})
          .build());

  // With shuffled inputs, the key is shuffled once.
  optimizerOptions_.broadcastSizeLimit = 1;
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(innerPlan).plan,
      matchScan("v")
          .shuffle({"k"})
          .hashJoinInner(
              matchScan("u").shuffle({"u_k"}).hashJoinInner(
                  matchScan("t")
                      .project({"t_k", "t_k + 1 as k1"})
                      .shuffle({"k1"}),
                  {.keys = {{"u_k = k1"}}}),
              {.keys = {{"k = u_k"}}})
          .project({"t_k", "k as u_k", "k"})
          .gather()
          .build());
}

// Two joins on the same computed key imply that their other keys are equal,
// so the two relations they join can join first.
TEST_P(JoinTest, impliedEqualityThroughComputedKey) {
  addTableWithStats(
      "t", {"t_k", "t_x"}, 1'000'000, {{"t_k", 100}, {"t_x", 100}});
  addTableWithStats("u", {"u_k"}, 100);
  addTableWithStats("v", {"k"}, 100);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t "
          "JOIN v ON t_k + 1 = k "
          "JOIN u ON t_k + 1 = u_k"),
      matchScan("t")
          .project({"t_k + 1 as k1"})
          .hashJoinInner(
              matchScan("v").hashJoinInner(
                  matchScan("u"), {.keys = {{"k = u_k"}}}),
              {.keys = {{"k1 = k"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  // The joins imply that 't_x' equals the computed key on every row of 't'
  // that matches. 't' joins 'v' and 'u' on one key, read from 't_x'.
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t "
          "JOIN v ON t_k + 1 = k "
          "JOIN u ON t_x = u_k AND u_k = k"),
      matchScan("t")
          .filter("t_x = t_k + 1")
          .hashJoinInner(
              matchScan("v").hashJoinInner(
                  matchScan("u"), {.keys = {{"k = u_k"}}}),
              {.keys = {{"t_x = k"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A condition that repeats a computed join key reads the key's column.
TEST_P(JoinTest, computedKeyInCondition) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("v", {"k", "x"}, 10'000);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t JOIN v ON t_k + 1 = k AND t_k + 1 < x"),
      matchScan("v")
          .hashJoinInner(
              matchScan("t").project({"t_k + 1 as k1"}),
              {.keys = {{"k = k1"}}, .filter = "x > k1"})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t LEFT JOIN v ON t_k + 1 = k AND t_k + 1 < x"),
      matchScan("v")
          .hashJoinRight(
              matchScan("t").project({"t_k + 1 as k1"}),
              {.keys = {{"k = k1"}}, .filter = "x > k1"})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A join above a semi join that projects a mark reads the key computed below
// it.
TEST_P(JoinTest, computedKeyUnderSemiProject) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000, {{"u_k", 100}});
  addTableWithStats("v", {"k", "x"}, 10'000);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT t_k, u_k "
          "FROM t "
          "JOIN u ON t_k + 1 = u_k "
          "WHERE t_k + 1 IN (SELECT k FROM v) OR t_x > 0"),
      matchScan("u")
          .hashJoinInner(
              matchScan("v").hashJoinRightSemiProject(
                  matchScan("t").project({"t_k", "t_x", "t_k + 1 as k1"}),
                  {.nullAware = true, .keys = {{"k = k1"}}}),
              {.keys = {{"u_k = k1"}}})
          .aliases({"t_k", "t_x", "u_k", "mark"})
          .filter("mark OR t_x > 0")
          .project({"t_k", "u_k"})
          .build());
}

// An anti join built on its preserved side outputs a computed key the join
// above reads.
TEST_P(JoinTest, computedKeyUnderReversedAnti) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("v", {"k", "x"}, 10'000);
  addTableWithStats("l", {"l_k"}, 1'000'000);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM t JOIN v ON t_k + 1 = k - 1 "
          "WHERE NOT EXISTS (SELECT 1 FROM l WHERE l_k = t_k + 1)"),
      matchScan("v")
          .project({"k - 1 as k1"})
          .hashJoinInner(
              matchScan("l")
                  .hashJoinRightSemiProject(
                      matchScan("t").project({"t_k + 1 as k2"}),
                      {.keys = {{"l_k = k2"}}})
                  .aliases({"k2", "mark"})
                  .filter("NOT mark")
                  .project({"k2"}),
              {.keys = {{"k1 = k2"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A key that reads two relations is computed once, above the join of the two.
// A condition there that reads the key reads its column.
TEST_P(JoinTest, computedKeyOverTwoRelations) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000);
  addTableWithStats("y", {"y_k", "y_a"}, 1'000'000);
  addTableWithStats("z", {"z_k", "z_a"}, 25);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM t, y, z, u "
          "WHERE t_k = y_k AND t_x = z_k "
          "AND t_x + y_a = z_a + 1 AND t_x + y_a = u_k + 2"),
      matchScan("u")
          .project({"u_k + 2 as k1"})
          .hashJoinInner(
              matchScan("y")
                  .hashJoinInner(
                      matchScan("t").hashJoinInner(
                          matchScan("z").project({"z_k", "z_a + 1 as k3"}),
                          {.keys = {{"t_x = z_k"}}}),
                      {.keys = {{"y_k = t_k"}}})
                  .project({"k3", "t_x + y_a as k2"})
                  .filter("k2 = k3"),
              {.keys = {{"k1 = k2"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM t, y, u "
          "WHERE t_k = y_k AND t_x + y_a = u_k + 2 AND t_x + y_a > t_k"),
      matchScan("u")
          .project({"u_k + 2 as k1"})
          .hashJoinInner(
              matchScan("y")
                  .hashJoinInner(matchScan("t"), {.keys = {{"y_k = t_k"}}})
                  .project({"t_k", "t_x + y_a as k2"})
                  .filter("t_k < k2"),
              {.keys = {{"k1 = k2"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A computed key over an unnested value is computed once, above the Unnest,
// for the condition there and the join above.
TEST_P(JoinTest, computedKeyOverUnnest) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000);
  addTableWithStats("v", {"k", "x"}, 10'000);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM t CROSS JOIN UNNEST(ARRAY[t_k, t_x]) AS r(e) "
          "JOIN v ON t_k = k AND e + 1 = x + 2 "
          "JOIN u ON e + 1 = u_k + 3"),
      matchScan("u")
          .project({"u_k + 3 as k1"})
          .hashJoinInner(
              matchScan("v")
                  .project({"k", "x + 2 as k3"})
                  .hashJoinInner(matchScan("t"), {.keys = {{"k = t_k"}}})
                  .project({"k3", "array[k, t_x] as arr"})
                  .unnest({"k3"}, {"arr"})
                  .aliases({"k3", "e"})
                  .project({"k3", "e + 1 as k2"})
                  .filter("k2 = k3"),
              {.keys = {{"k1 = k2"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// Above a counting semi join, which outputs only its probe side, a computed key
// of the build side is computed again over the probe column that its input
// equals.
TEST_P(JoinTest, computedKeyThroughCountingSemi) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000);
  addTableWithStats("v", {"k", "x"}, 10'000);
  addTableWithStats("z", {"z_k", "z_a"}, 25);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM (SELECT t_k FROM t JOIN v ON t_k + 1 = k - 1 "
          "INTERSECT ALL SELECT u_k FROM u) "
          "JOIN z ON t_k + 1 = z_k"),
      matchScan("u")
          .hashJoin(
              matchScan("v")
                  .project({"k - 1 as k1"})
                  .hashJoinInner(
                      matchScan("t").project({"t_k", "t_k + 1 as k2"}),
                      {.keys = {{"k1 = k2"}}}),
              core::JoinType::kCountingLeftSemiFilter,
              {.keys = {{"u_k = t_k"}}})
          .project({"u_k + 1 as k3"})
          .hashJoinInner(matchScan("z"), {.keys = {{"k3 = z_k"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A component joined on a computed key computes the key under cross products
// with other components, and drops it above the join that reads it.
TEST_P(JoinTest, computedKeyUnderCrossProduct) {
  addTableWithStats("t", {"t_k", "t_x"}, 25);
  addTableWithStats("u", {"u_k"}, 150'000);
  addTableWithStats("v", {"k", "x"}, 10'000);
  addTableWithStats("z", {"z_k", "z_a"}, 25);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan("SELECT t_k, k, u_k FROM t, u, z, v WHERE t_k + 1 = k"),
      matchScan("u")
          .nestedLoopJoin(matchScan("v").hashJoinInner(
              matchScan("t").project({"t_k", "t_k + 1 as k1"}),
              {.keys = {{"k = k1"}}, .outputColumnNames = {{"k", "t_k"}}}))
          .nestedLoopJoin(matchScan("z"))
          .project({"t_k", "k", "u_k"})
          .build());
}

// Without statistics, joins follow the written join tree and compute each key
// once. A join graph written with a cross join first is reordered to join
// connected relations. A nested join runs before the join above it, also when
// the outer relation shares a key with both of the nested join's operands.
TEST_P(JoinTest, joinOrderWithoutStats) {
  testConnector_->addTable("t", ROW({"a"}, BIGINT()));
  testConnector_->addTable("u", ROW({"b"}, BIGINT()));
  testConnector_->addTable("v", ROW({"c", "d"}, BIGINT()));
  testConnector_->addTable("w", ROW({"e"}, BIGINT()));

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) "
          "FROM t, u, v, w "
          "WHERE b + 5 = d AND a + 1 = c - 1 AND a + 1 = e * 2"),
      matchScan("v")
          .project({"d", "c - 1 as k1"})
          .hashJoinInner(
              matchScan("t").project({"a + 1 as k2"}), {.keys = {{"k1 = k2"}}})
          .hashJoinInner(
              matchScan("u").project({"b + 5 as k3"}), {.keys = {{"d = k3"}}})
          .hashJoinInner(
              matchScan("w").project({"e * 2 as k4"}), {.keys = {{"k2 = k4"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t "
          "LEFT JOIN u ON a + 1 = b "
          "LEFT JOIN w ON a + 1 = e"),
      matchScan("t")
          .project({"a + 1 as k"})
          .hashJoinLeft(matchScan("u"), {.keys = {{"k = b"}}})
          .hashJoinLeft(matchScan("w"), {.keys = {{"k = e"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t JOIN (u RIGHT JOIN w ON b = e) ON a = e"),
      matchScan("t")
          .hashJoinInner(
              matchScan("u").hashJoinRight(
                  matchScan("w"), {.keys = {{"b = e"}}}),
              {.keys = {{"a = e"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t JOIN (u JOIN w ON b = e) ON a = e"),
      matchScan("t")
          .hashJoinInner(
              matchScan("u").hashJoinInner(
                  matchScan("w"), {.keys = {{"b = e"}}}),
              {.keys = {{"a = b"}}})
          .singleAggregation({}, {"count(*)"})
          .build());

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT count(*) FROM t RIGHT JOIN (u JOIN w ON b = e) ON a = e"),
      matchScan("t")
          .hashJoinRight(
              matchScan("u").hashJoinInner(
                  matchScan("w"), {.keys = {{"b = e"}}}),
              {.keys = {{"a = b"}}})
          .singleAggregation({}, {"count(*)"})
          .build());
}

// A part of an expression that reads one relation of a join tree is computed
// at that relation when the relation has fewer rows than the tree: wherever the
// query writes it, under any join of the tree, and with every join of a group
// the planner orders left in that group. Only a part whose result is no wider
// than what it reads moves: a fixed-width primitive, or a value no more nested
// than a complex column it reads.
TEST_P(JoinTest, smallRelationExpression) {
  if (!useV2_) {
    return;
  }
  addTableWithStats("t", {"t_k"}, 150'000);
  addTableWithStats("u", {"u_k"}, 25);
  addTableWithStats("v", {"v_k"}, 1'000);

  const auto arrayAgg = [] {
    return matchScan("u").singleAggregation({}, {"array_agg(u_k) as a"});
  };
  const std::vector<std::pair<std::string, std::shared_ptr<core::PlanMatcher>>>
      cases = {
          {"SELECT t_k + m "
           "FROM t, (SELECT array_max(array_agg(u_k)) * 2 AS m FROM u)",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_max(a) * 2 as m"}))
               .project({"t_k + m"})
               .build()},
          {"SELECT t_k + array_max(a) * 2 "
           "FROM t, (SELECT array_agg(u_k) AS a FROM u)",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_max(a) * 2 as m"}))
               .project({"t_k + m"})
               .build()},
          {"SELECT t_k * 2 + array_max(a) "
           "FROM t, (SELECT array_agg(u_k) AS a FROM u)",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_max(a) as m"}))
               .project({"t_k * 2 + m"})
               .build()},
          {"SELECT t_k + v_k + array_max(a) * 2 "
           "FROM t, (SELECT array_agg(u_k) AS a FROM u), v",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_max(a) * 2 as m"}))
               .nestedLoopJoin(matchScan("v"))
               .project({"t_k + v_k + m"})
               .build()},
          {"SELECT t_k + array_max(a) * 2 "
           "FROM t JOIN ("
           "  SELECT a, b "
           "  FROM (SELECT array_agg(u_k) AS a FROM u), "
           "    (SELECT max(u_k) AS b FROM u)"
           ") ON t_k = b",
           matchScan("t")
               .hashJoinInner(
                   matchScan("u").aliases({"k"}).singleAggregation(
                       {}, {"max(k) as b"}),
                   {.keys = {{"t_k = b"}}})
               .nestedLoopJoin(arrayAgg().project({"array_max(a) * 2 as m"}))
               .project({"t_k + m"})
               .build()},
          {"SELECT t_k + array_max(a) * 2 "
           "FROM t LEFT JOIN (SELECT array_agg(u_k) AS a FROM u) ON true "
           "WHERE array_max(a) > 0",
           matchScan("t")
               .nestedLoopJoin(
                   arrayAgg()
                       .filter("array_max(a) > 0")
                       .project({"array_max(a) * 2 as m"}))
               .project({"t_k + m"})
               .build()},
          {"SELECT sum(t_k * array_max(a)) "
           "FROM t, (SELECT array_agg(u_k) AS a FROM u)",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_max(a) as m"}))
               .project({"t_k * m as p"})
               .singleAggregation({}, {"sum(p)"})
               .build()},
          {"SELECT contains(array_sort(a), t_k) "
           "FROM t, (SELECT array_agg(u_k) AS a FROM u)",
           matchScan("t")
               .nestedLoopJoin(arrayAgg().project({"array_sort(a) as s"}))
               .project({"contains(s, t_k)"})
               .build()},
          {"SELECT t_k + cardinality(sequence(1, m)) "
           "FROM t, (SELECT max(u_k) AS m FROM u)",
           matchScan("t")
               .nestedLoopJoin(
                   matchScan("u")
                       .singleAggregation({}, {"max(u_k) as m"})
                       .project({"cardinality(sequence(1, m)) as c"}))
               .project({"t_k + c"})
               .build()},
          {"SELECT contains(sequence(1, m), t_k) "
           "FROM t, (SELECT max(u_k) AS m FROM u)",
           matchScan("t")
               .nestedLoopJoin(
                   matchScan("u").singleAggregation({}, {"max(u_k) as m"}))
               .project({"contains(sequence(1, m), t_k)"})
               .build()},
      };
  for (const auto& [query, matcher] : cases) {
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(parseSelect(query)), matcher);
  }
}

// A key expression over a null-extended side is reevaluated above the join.
TEST_P(JoinTest, nullExtendedJoinKey) {
  addTableWithStats("t", {"t_k"}, 150'000);
  addTableWithStats("u", {"u_k"}, 25);
  addTableWithStats("v", {"k"}, 10'000);
  optimizerOptions_.broadcastSizeLimit = 1;

  auto query =
      "SELECT t_k, u_k, k "
      "FROM t "
      "LEFT JOIN u ON t_k = coalesce(u_k, 0) "
      "JOIN v ON coalesce(u_k, 0) = k";
  SCOPED_TRACE(query);

  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .hashJoinLeft(
              matchScan("u").project({"u_k", "coalesce(u_k, 0) as first_key"}),
              {.keys = {{"t_k = first_key"}},
               .outputColumnNames = {{"t_k", "u_k"}}})
          .project({"t_k", "u_k", "coalesce(u_k, 0) as second_key"})
          .hashJoinInner(
              matchScan("v"),
              {.keys = {{"second_key = k"}},
               .outputColumnNames = {{"t_k", "u_k", "k"}}})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .shuffle({"t_k"})
          .hashJoinLeft(
              matchScan("u")
                  .project({"u_k", "coalesce(u_k, 0) as first_key"})
                  .shuffle({"first_key"}),
              {.keys = {{"t_k = first_key"}},
               .outputColumnNames = {{"t_k", "u_k"}}})
          .project({"t_k", "u_k", "coalesce(u_k, 0) as second_key"})
          .shuffle({"second_key"})
          .hashJoinInner(
              matchScan("v").shuffle({"k"}),
              {.keys = {{"second_key = k"}},
               .outputColumnNames = {{"t_k", "u_k", "k"}}})
          .gather()
          .build());
}

TEST_P(JoinTest, nonNullJoinKey) {
  addTableWithStats("large_table", {"a"}, 10'000);
  addTableWithStats("medium_table", {"x"}, 1'000);
  addTableWithStats("small_table", {"k"}, 100);
  optimizerOptions_.broadcastSizeLimit = 1;

  {
    SCOPED_TRACE("Top-level COALESCE");
    const auto logicalPlan = parseSelect(
        "SELECT t.a, v.k "
        "FROM (large_table t JOIN medium_table u ON coalesce(t.a, 0) = u.x) "
        "LEFT JOIN small_table v ON coalesce(u.x, 0) = v.k");

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("large_table")
            .project({"a", "coalesce(a, 0) as key"})
            .hashJoinInner(matchScan("medium_table"), {.keys = {{"key = x"}}})
            .hashJoinLeft(matchScan("small_table"), {.keys = {{"x = k"}}})
            .build());

    // The inner join's output is partitioned on 'key', which equals 'x', so
    // the left join reads it without a shuffle.
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("large_table")
            .project({"a", "coalesce(a, 0) as key"})
            .shuffle({"key"})
            .hashJoinInner(
                matchScan("medium_table").shuffle({"x"}),
                {.keys = {{"key = x"}}})
            .hashJoinLeft(
                matchScan("small_table").shuffle({"k"}), {.keys = {{"x = k"}}})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("Nested COALESCE");
    const auto query =
        "SELECT t.a, v.k "
        "FROM (large_table t JOIN medium_table u ON coalesce(t.a, 0) = u.x) "
        "LEFT JOIN small_table v ON coalesce(t.a, u.x, 0) + 1 = v.k";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("large_table")
            .project({"a", "coalesce(a, 0) as first_key"})
            .hashJoinInner(
                matchScan("medium_table"),
                {.keys = {{"first_key = x"}},
                 .outputColumnNames = {{"a", "x"}}})
            .project({"a", "coalesce(a, x) + 1 as second_key"})
            .hashJoinLeft(
                matchScan("small_table"),
                {.keys = {{"second_key = k"}},
                 .outputColumnNames = {{"a", "k"}}})
            .build());
  }
}

TEST_P(JoinTest, pushdownFilterThroughJoin) {
  testConnector_->addTable("t", ROW({"t_id", "t_data"}, BIGINT()));
  testConnector_->addTable("u", ROW({"u_id", "u_data"}, BIGINT()));

  auto makePlan = [&](lp::JoinType joinType) {
    auto ctx = makeContext();
    return lp::PlanBuilder{ctx}
        .tableScan("t")
        .join(lp::PlanBuilder{ctx}.tableScan("u"), "t_id = u_id", joinType)
        .filter("t_data IS NULL")
        .filter("u_data IS NULL")
        .build();
  };

  {
    SCOPED_TRACE("Inner Join");
    auto logicalPlan = makePlan(lp::JoinType::kInner);
    auto matcher =
        matchScan("t")
            .filter("t_data IS NULL")
            .hashJoin(
                matchScan("u").filter("u_data IS NULL"), core::JoinType::kInner)
            .projectIf(useV2_, {"t_id", "t_data", "t_id as u_id", "u_data"})
            .build();
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    SCOPED_TRACE("Left Join");
    auto logicalPlan = makePlan(lp::JoinType::kLeft);
    auto matcher = matchScan("t")
                       .filter("t_data IS NULL")
                       .hashJoin(matchScan("u"), core::JoinType::kLeft)
                       .filter("u_data IS NULL")
                       .build();
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    SCOPED_TRACE("Right Join");
    auto logicalPlan = makePlan(lp::JoinType::kRight);
    // V2 is better: it eliminates an identity Project above the join.
    auto matcher =
        matchScan("t")
            .hashJoin(
                matchScan("u").filter("u_data IS NULL"), core::JoinType::kRight)
            .filter("t_data IS NULL")
            .projectIf(!useV2_, {"t_id", "t_data", "u_id", "u_data"})
            .build();
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    SCOPED_TRACE("Full Join");
    auto logicalPlan = makePlan(lp::JoinType::kFull);
    // Conjunct order doesn't affect predicate semantics.
    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"), core::JoinType::kFull)
                       .filter(
                           useV2_ ? "u_data IS NULL AND t_data IS NULL"
                                  : "t_data IS NULL AND u_data IS NULL")
                       .build();
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// A filter between two joins does not stop them being reordered.
TEST_P(JoinTest, filterBetweenJoins) {
  // 'events' joins 'tags' ten to one, so the outer join alone produces ten
  // thousand rows, while 'picks' reduces 'events' to three.
  addTableWithStats("events", {"x", "k"}, 1'000, {{"k", 100}});
  addTableWithStats("tags", {"bk", "b"}, 1'000, {{"bk", 100}});
  addTableWithStats("picks", {"tx"}, 3);

  // The predicate admits a null 'b', so it does not turn the outer join inner
  // and cannot move into either input.
  {
    auto query =
        "SELECT count(*) FROM events LEFT JOIN tags ON events.k = tags.bk "
        "JOIN picks ON events.x = picks.tx "
        "WHERE tags.b IS NULL OR tags.b > 5";
    SCOPED_TRACE(query);

    auto matcher = matchScan("tags")
                       .hashJoinRight(
                           matchScan("events").hashJoinInner(
                               matchScan("picks"), {.keys = {{"x = tx"}}}),
                           {.keys = {{"bk = k"}}})
                       .filter("b IS NULL OR b > 5")
                       .projectNone()
                       .singleAggregation({}, {"count(*)"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
  }

  // Under a full outer join the predicate reads a side the join null-extends,
  // so it stays above the join, and the left join with 'picks' stays above it.
  // 'picks' joins on the left to keep the full outer join from collapsing to an
  // inner one.
  {
    auto query =
        "SELECT count(*) FROM events FULL OUTER JOIN tags ON events.k = tags.bk "
        "LEFT JOIN picks ON events.x = picks.tx "
        "WHERE tags.b IS NULL OR tags.b > 5";
    SCOPED_TRACE(query);

    auto matcher = matchScan("events")
                       .hashJoin(matchScan("tags"), core::JoinType::kFull)
                       .filter("b IS NULL OR b > 5")
                       .hashJoinLeft(matchScan("picks"), {.keys = {{"x = tx"}}})
                       .singleAggregation({}, {"count(*)"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
  }
}

// A filter above a join tree runs once the joins it reads are done, as a filter
// between two joins does. It stays above when a conjunct is nondeterministic,
// when it reads the mark of the join below it or a column of an Unnest placed
// above the joins, and when join planning cannot cost an order and keeps the
// written one.
TEST_P(JoinTest, filterAboveJoins) {
  // Each row of 't' matches 5,000 rows of 'r', so the joins put the LEFT join
  // first.
  addTableWithStats("t", {"k", "rk", "x"}, 1'000, {{"rk", 10}, {"x", 100}});
  addTableWithStats("r", {"rk", "y"}, 50'000, {{"rk", 10}});
  addTableWithStats("u", {"k", "v"}, 1'000);

  {
    SCOPED_TRACE("Moves");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM t "
            "JOIN r ON r.rk = t.rk "
            "LEFT JOIN u ON u.k = t.k "
            "WHERE coalesce(u.v, 0) < t.x"),
        matchScan("r")
            .hashJoin(
                matchScan("t")
                    .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                    .filter("x > coalesce(v, 0)"),
                velox::core::JoinType::kInner)
            .project({"k"})
            .build());
  }

  {
    SCOPED_TRACE("A nondeterministic conjunct");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM t "
            "JOIN r ON r.rk = t.rk "
            "LEFT JOIN u ON u.k = t.k "
            "WHERE coalesce(u.v, 0) < rand() * 10"),
        matchScan("r")
            .hashJoin(
                matchScan("t").hashJoin(
                    matchScan("u"), velox::core::JoinType::kLeft),
                velox::core::JoinType::kInner)
            .filter("cast(coalesce(v, 0) as double) < rand() * 10e0")
            .project({"k"})
            .build());
  }

  {
    SCOPED_TRACE("The mark of the join below");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM t "
            "WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k) OR t.x > 50"),
        matchScan("t")
            .hashJoin(matchScan("u"), velox::core::JoinType::kLeftSemiProject)
            .aliases({std::nullopt, std::nullopt, "m"})
            .filter("m OR x > 50")
            .project({"k"})
            .build());
  }

  addTableWithStats("s", {"k"}, 1'000);
  {
    SCOPED_TRACE("The mark of a join made a leaf");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM ("
            "  SELECT k, rk, x, EXISTS (SELECT 1 FROM s WHERE s.k = t.k) AS e "
            "  FROM t) t "
            "JOIN r ON r.rk = t.rk AND (t.e OR r.y > 0) "
            "LEFT JOIN u ON u.k = t.k "
            "WHERE t.e OR coalesce(u.v, 0) < t.x"),
        matchScan("r")
            .aliases({"r_rk"})
            .project({"r_rk", "y > 0 AS p"})
            .hashJoin(
                matchScan("t")
                    .hashJoin(
                        matchScan("s"), velox::core::JoinType::kLeftSemiProject)
                    .aliases({std::nullopt, std::nullopt, std::nullopt, "e"})
                    .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                    .filter("e OR x > coalesce(v, 0)"),
                velox::core::JoinType::kInner,
                {.filter = "e OR p"})
            .project({"k"})
            .build());
  }

  {
    SCOPED_TRACE("A column of an Unnest placed above the joins");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k, z.e "
            "FROM t "
            "CROSS JOIN UNNEST(ARRAY[t.k, t.x]) AS z(e) "
            "LEFT JOIN u ON u.k = t.k "
            "WHERE z.e > coalesce(u.v, 0)"),
        matchScan("t")
            .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
            .project({"k", "v", "array_constructor(k, x) as a"})
            .unnest({"k", "v"}, {"a"})
            .aliases({std::nullopt, std::nullopt, "e"})
            .project({"k", "e", "v"})
            .filter("e > coalesce(v, 0)")
            .project({"k", "e"})
            .build());
  }

  addTableWithStats("q", {"c"}, 10);
  {
    SCOPED_TRACE("A relation only an outer join's condition reads");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM t "
            "CROSS JOIN q "
            "JOIN r ON r.rk = t.rk "
            "LEFT JOIN u ON u.k = t.k AND u.v > q.c "
            "WHERE coalesce(u.v, 0) < t.x"),
        matchScan("t")
            .nestedLoopJoin(matchScan("q"))
            .hashJoin(
                matchScan("u"),
                velox::core::JoinType::kLeft,
                {.filter = "c < v"})
            .filter("x > coalesce(v, 0)")
            .hashJoin(matchScan("r"), velox::core::JoinType::kInner)
            .project({"k"})
            .build());
  }

  // 'w' has no statistics for its key, so the joins keep their written order.
  testConnector_->addTable("w", ROW({"k", "v"}, BIGINT()))
      ->setStats(1'000, {{"v", {.numDistinct = 1'000}}});
  {
    SCOPED_TRACE("Joins without an order");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT t.k "
            "FROM t "
            "JOIN r ON r.rk = t.rk "
            "LEFT JOIN w ON w.k = t.k "
            "WHERE coalesce(w.v, 0) < t.x"),
        matchScan("r")
            .hashJoin(matchScan("t"), velox::core::JoinType::kInner)
            .hashJoin(matchScan("w"), velox::core::JoinType::kLeft)
            .filter("x > coalesce(v, 0)")
            .project({"k"})
            .build());
  }
}

// The conjuncts of a filter above a join tree are not costed, so the joins keep
// the order they have with the filter on top. Here a conjunct reading 'u' and
// 't' could first run in the join of 't' with 'r ⟕ u', where costing it would
// estimate the padded 'v' as never NULL.
TEST_P(JoinTest, filterAboveJoinsOrder) {
  addTableWithStats("t", {"k", "x"}, 1'000'000, {{"x", 1'000}});
  addTableWithStats("w", {"k"}, 1'000'000);
  addTableWithStats("r", {"k", "j"}, 1'000'000);
  addTableWithStats("u", {"j", "v"}, 1'000);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT t.k "
          "FROM t "
          "JOIN w ON w.k = t.k "
          "JOIN r ON r.k = t.k "
          "LEFT JOIN u ON u.j = r.j "
          "WHERE u.v IS NULL OR u.v = t.x"),
      matchScan("t")
          .hashJoin(
              matchScan("r").hashJoin(
                  matchScan("w"), velox::core::JoinType::kInner),
              velox::core::JoinType::kInner)
          .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
          .filter("v IS NULL OR x = v")
          .project({"k"})
          .build());
}

// A conjunct of a filter above a join tree runs once the joins it reads are
// done and returns the rows of the written order. It can raise an error on a
// row that a later join, or the join that applies it, discards: SQL does not
// keep a failing row out of reach. The written join order keeps the filter
// above every join and returns the rows.
TEST_P(JoinTest, filterAboveJoinsResults) {
  // The outcomes follow from v2's placement, which the plans pin.
  if (!useV2_) {
    return;
  }
  testConnector_->addTable("t", ROW({"k", "b"}, BIGINT()))
      ->addData(makeRowVector({
          makeFlatVector<int64_t>({1, 2}),
          makeFlatVector<int64_t>({1, 0}),
      }));
  // Many rows of 'r' match k = 1 and none matches k = 2, so the joins put the
  // LEFT join with 'u' first and 'r' on the probe side.
  testConnector_->addTable("r", ROW({"k", "x"}, BIGINT()))
      ->addData(makeRowVector({
          makeFlatVector<int64_t>(100, [](auto /*row*/) { return 1; }),
          makeFlatVector<int64_t>(100, [](auto /*row*/) { return 5'000; }),
      }));
  testConnector_->addTable("u", ROW({"k", "v"}, BIGINT()))
      ->addData(makeRowVector({
          makeFlatVector<int64_t>({1}),
          makeFlatVector<int64_t>({1}),
      }));
  const MultiFragmentPlan::Options singleNode{
      .maxRemotePartitions = 1,
      .maxLocalPartitions = 1,
  };
  const auto expected = makeRowVector(
      {makeFlatVector<int64_t>(100, [](auto /*row*/) { return 1; })});

  {
    SCOPED_TRACE("Rows");
    const auto logicalPlan = parseSelect(
        "SELECT t.k "
        "FROM t "
        "JOIN r ON r.k = t.k "
        "LEFT JOIN u ON u.k = t.k "
        "WHERE coalesce(u.v, t.b) >= 1");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("r")
            .hashJoin(
                matchScan("t")
                    .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                    .filter("coalesce(v, b) >= 1"),
                velox::core::JoinType::kInner)
            .project({"k"})
            .build());
    checkSameSingleNode(logicalPlan, {expected});
  }

  {
    SCOPED_TRACE("A row a later join discards");
    const auto logicalPlan = parseSelect(
        "SELECT t.k "
        "FROM t "
        "JOIN r ON r.k = t.k "
        "LEFT JOIN u ON u.k = t.k "
        "WHERE 1000 / coalesce(u.v, t.b) > 0");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("r")
            .hashJoin(
                matchScan("t")
                    .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                    .filter("1000 / coalesce(v, b) > 0"),
                velox::core::JoinType::kInner)
            .project({"k"})
            .build());
    VELOX_ASSERT_THROW(runVelox(logicalPlan, singleNode), "division by zero");
    optimizerOptions_.syntacticJoinOrder = true;
    checkSameSingleNode(logicalPlan, {expected});
    optimizerOptions_.syntacticJoinOrder = false;
  }

  {
    SCOPED_TRACE("A row the join that applies it discards");
    const auto logicalPlan = parseSelect(
        "SELECT t.k "
        "FROM t "
        "JOIN r ON r.k = t.k "
        "LEFT JOIN u ON u.k = t.k "
        "WHERE 1000 / coalesce(u.v, t.b) < r.x");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("r")
            .hashJoinInner(
                matchScan("t")
                    .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                    .project({"k", "b", "v", "1000 / coalesce(v, b) as d"}),
                {.filter = "x > d"})
            .project({"k"})
            .build());
    VELOX_ASSERT_THROW(runVelox(logicalPlan, singleNode), "division by zero");
    optimizerOptions_.syntacticJoinOrder = true;
    checkSameSingleNode(logicalPlan, {expected});
    optimizerOptions_.syntacticJoinOrder = false;
  }
}

TEST_P(JoinTest, constantOnNullProducingSide) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    // The constant originates in the right input's scope.
    const auto query =
        "SELECT CASE WHEN u.y = 1 THEN 10 ELSE t.b END "
        "FROM t LEFT JOIN (SELECT x, y FROM u WHERE y = 1) u "
        "ON t.a = u.x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeft(
                matchScan("u").filter("y = 1").project({"x", "1 as y"}),
                {.keys = {{"a = x"}}, .outputColumnNames = {{"b", "y"}}})
            .project({"if(y = 1, 10, b)"})
            .build());
  }

  {
    // The constant originates in the outer join condition.
    const auto query =
        "SELECT CASE WHEN u.y = 1 THEN 10 ELSE t.b END "
        "FROM t LEFT JOIN u ON t.a = u.x AND u.y = 1";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeft(
                matchScan("u").filter("y = 1"),
                {.keys = {{"a = x"}}, .outputColumnNames = {{"b", "y"}}})
            .project({"if(y = 1, 10, b)"})
            .build());
  }
}

TEST_P(JoinTest, constantInInnerJoinCondition) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  const auto query =
      "SELECT CASE WHEN u.y = 1 THEN 10 ELSE t.b END "
      "FROM t JOIN u ON t.a = u.x AND u.y = 1";
  SCOPED_TRACE(query);
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(query),
      matchScan("t")
          .hashJoinInner(
              matchScan("u").filter("y = 1").project({"x"}),
              {.keys = {{"a = x"}}})
          .project({"10"})
          .build());
}

TEST_P(JoinTest, constantInnerJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "JOIN (SELECT * FROM u WHERE x = 1) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .project({"b"})
            .nestedLoopJoin(matchScan("u").filter("x = 1").project({"y"}))
            .build());
  }

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "JOIN (SELECT * FROM u WHERE x = 2) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matchValues().build());
  }
}

TEST_P(JoinTest, constantOuterJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "LEFT JOIN (SELECT * FROM u WHERE x = 2) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t").filter("a = 1").project({"b", "null"}).build());
  }

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "RIGHT JOIN (SELECT * FROM u WHERE x = 2) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("u").filter("x = 2").project({"null", "y"}).build());
  }

  {
    const auto query =
        "SELECT t.b, v.k FROM t "
        "LEFT JOIN (VALUES CAST(NULL AS BIGINT)) AS v(k) ON t.a = v.k";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query), matchScan("t").project({"b", "null"}).build());
  }
}

TEST_P(JoinTest, constantFullOuterJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "FULL JOIN (SELECT * FROM u WHERE x = 1) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .project({"b"})
            .nestedLoopJoinFull(matchScan("u").filter("x = 1").project({"y"}))
            .build());
  }

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE a = 1) t "
        "FULL JOIN (SELECT * FROM u WHERE x = 2) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .project({"b", "null"})
            .localPartition(
                matchScan("u").filter("x = 2").project({"null", "y"}))
            .build());
  }

  {
    const auto query =
        "SELECT t.b, v.k FROM t "
        "FULL JOIN (VALUES CAST(NULL AS BIGINT)) AS v(k) ON t.a = v.k";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"b", "null as k"})
            .localPartition(
                matchValues<int64_t>(
                    {"b", "k"}, {{std::nullopt, std::nullopt}}))
            .build());
  }

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE false) t "
        "FULL JOIN u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query), matchScan("u").project({"null", "y"}).build());
  }

  {
    const auto query =
        "SELECT t.b, u.y "
        "FROM (SELECT * FROM t WHERE false) t "
        "FULL JOIN (SELECT * FROM u WHERE false) u ON a = x";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matchValues().build());
  }
}

TEST_P(JoinTest, constantSemiFilterJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT b FROM t WHERE a IN (SELECT x FROM u WHERE x = 1)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .nestedLoopJoinLeftSemiProject(
                matchScan("u").filter("x = 1").projectNone())
            .aliases({"b", "mark"})
            .filter("mark")
            .project({"b"})
            .build());
  }

  {
    const auto query =
        "SELECT b FROM (SELECT * FROM t WHERE a = 1) t "
        "WHERE a IN (SELECT x FROM u)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .project({"b"})
            .nestedLoopJoinLeftSemiProject(
                matchScan("u").filter("x = 1").projectNone())
            .aliases({"b", "mark"})
            .filter("mark")
            .project({"b"})
            .build());
  }

  {
    const auto query =
        "SELECT b FROM (SELECT * FROM t WHERE a = 1) t "
        "WHERE a IN (SELECT x FROM u WHERE x = 1)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .filter("a = 1")
            .project({"b"})
            .nestedLoopJoinLeftSemiProject(
                matchScan("u").filter("x = 1").projectNone())
            .aliases({"b", "mark"})
            .filter("mark")
            .project({"b"})
            .build());
  }

  for (const std::string& query : {
           "SELECT b FROM (SELECT * FROM t WHERE a = 1) t "
           "WHERE a IN (SELECT x FROM u WHERE x = 2)",
           "SELECT b FROM t WHERE a IN ("
           "SELECT x FROM (VALUES CAST(NULL AS BIGINT)) AS build(x))",
           "SELECT b FROM t WHERE a IN (SELECT x FROM u WHERE false)",
       }) {
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matchValues().build());
  }
}

// A query whose join input is empty plans to an empty Values, with no Filter
// for a conjunct held above the join.
TEST_P(JoinTest, conjunctAboveEmptyJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  const auto query =
      "SELECT b "
      "FROM t "
      "WHERE ((a = 1 AND a = 2 AND b = 10) OR (a = 3 AND a = 4)) "
      "  AND (b IN (SELECT y FROM u) OR a > 100)";
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(query), matchEmptyValues().project({"b"}).build());
}

TEST_P(JoinTest, constantSemiProjectJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  const auto query = "SELECT b, a IN (SELECT x FROM u WHERE x = 1) FROM t";
  SCOPED_TRACE(query);
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(query),
      matchScan("t")
          .nestedLoopJoinLeftSemiProject(
              matchScan("u").filter("x = 1").projectNone())
          .aliases({"b", "a", "has_rows"})
          .project({"b", "if(has_rows, a = 1, false)"})
          .build());

  {
    const auto emptyBuild =
        "SELECT b, a IN (SELECT x FROM u WHERE false) FROM t";
    SCOPED_TRACE(emptyBuild);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(emptyBuild),
        matchScan("t").project({"b", "false"}).build());
  }

  {
    const auto nullBuildKey =
        "SELECT b, a IN ("
        "SELECT x FROM (VALUES CAST(NULL AS BIGINT)) AS build(x)) FROM t";
    SCOPED_TRACE(nullBuildKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(nullBuildKey),
        matchScan("t").project({"b", "null"}).build());
  }

  {
    const auto nullProbeKey =
        "SELECT b, CAST(NULL AS BIGINT) IN (SELECT x FROM u) FROM t";
    SCOPED_TRACE(nullProbeKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(nullProbeKey),
        matchScan("t")
            .nestedLoopJoinLeftSemiProject(matchScan("u"))
            .aliases({"b", "has_rows"})
            .project({"b", "if(has_rows, null, false)"})
            .build());
  }

  {
    const auto constantProbeKey =
        "SELECT b, a IN (SELECT x FROM u) FROM t WHERE a = 1";
    SCOPED_TRACE(constantProbeKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(constantProbeKey),
        matchScan("t")
            .filter("a = 1")
            .project({"1", "b"})
            .aliases({"probe_key", "b"})
            .hashJoin(
                matchScan("u").filter("x = 1 OR x IS NULL"),
                core::JoinType::kLeftSemiProject,
                {.keys = {{"probe_key = x"}}})
            .aliases({"b", "mark"})
            .project({"b", "mark"})
            .build());
  }
}

TEST_P(JoinTest, constantAntiJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    const auto constantBuildKey =
        "SELECT b FROM t WHERE a NOT IN (SELECT x FROM u WHERE x = 1)";
    SCOPED_TRACE(constantBuildKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(constantBuildKey),
        matchScan("t")
            .project({"b", "a = 1 OR a IS NULL"})
            .aliases({"b", "condition"})
            .nestedLoopJoinLeftSemiProject(
                matchScan("u").filter("x = 1").projectNone(), "condition")
            .aliases({"b", "mark"})
            .filter("not(mark)")
            .project({"b"})
            .build());
  }

  {
    const auto constantProbeKey =
        "SELECT b FROM t WHERE a = 1 AND a NOT IN (SELECT x FROM u)";
    SCOPED_TRACE(constantProbeKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(constantProbeKey),
        matchScan("t")
            .filter("a = 1")
            .project({"b"})
            .nestedLoopJoinLeftSemiProject(
                matchScan("u").filter("x = 1 OR x IS NULL"))
            .aliases({"b", "mark"})
            .filter("not(mark)")
            .project({"b"})
            .build());
  }

  {
    const auto nullBuildKey =
        "SELECT b FROM t WHERE a NOT IN ("
        "SELECT x FROM (VALUES CAST(NULL AS BIGINT)) AS build(x))";
    SCOPED_TRACE(nullBuildKey);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(nullBuildKey), matchValues().build());
  }

  {
    const auto nullProbeKey =
        "SELECT b FROM t WHERE CAST(NULL AS BIGINT) NOT IN (SELECT x FROM u)";
    SCOPED_TRACE(nullProbeKey);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(nullProbeKey),
        matchScan("t")
            .nestedLoopJoinLeftSemiProject(matchScan("u"))
            .aliases({"b", "mark"})
            .filter("not(mark)")
            .project({"b"})
            .build());
  }

  {
    const auto emptyBuild =
        "SELECT b FROM t WHERE a NOT IN (SELECT x FROM u WHERE false)";
    SCOPED_TRACE(emptyBuild);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(emptyBuild), matchScan("t").build());
  }
}

// A non-deterministic predicate between two joins stays where it was written.
TEST_P(JoinTest, nonDeterministicFilterBetweenJoins) {
  addTableWithStats("events", {"x", "k"}, 1'000, {{"k", 100}});
  addTableWithStats("tags", {"bk", "b"}, 1'000, {{"bk", 100}});
  addTableWithStats("picks", {"tx"}, 3);

  // The semi join cannot duplicate rows, which is what lets the predicate
  // settle between the two joins.
  auto query =
      "SELECT count(*) FROM events JOIN tags ON events.k = tags.bk "
      "WHERE tags.b > 10000 * rand() "
      "AND events.x IN (SELECT tx FROM picks)";
  SCOPED_TRACE(query);

  auto matcher =
      matchScan("events")
          .hashJoinInner(matchScan("tags"), {.keys = {{"k = bk"}}})
          .filter("b::double > 10000.0 * rand()")
          .hashJoin(matchScan("picks"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({}, {"count(*)"})
          .build();

  AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
}

TEST_P(JoinTest, hyperEdge) {
  testConnector_->addTable("t", ROW({"t_id", "t_key", "t_data"}, BIGINT()));
  testConnector_->addTable("u", ROW({"u_id", "u_key", "u_data"}, BIGINT()));
  testConnector_->addTable("v", ROW({"v_key", "v_data"}, BIGINT()));

  auto ctx = makeContext();
  auto logicalPlan = lp::PlanBuilder{ctx}
                         .from({"t", "u"})
                         .filter("t_id = u_id")
                         .leftJoin(
                             lp::PlanBuilder{ctx}.tableScan("v"),
                             "t_key = v_key AND u_key = v_key")
                         .build();

  auto matcher = matchScan("t")
                     .hashJoin(matchScan("u"), core::JoinType::kInner)
                     .hashJoin(matchScan("v"), core::JoinType::kLeft)
                     .projectIf(
                         useV2_,
                         {"t_id",
                          "t_key",
                          "t_data",
                          "t_id as u_id",
                          "u_key",
                          "u_data",
                          "v_key",
                          "v_data"})
                     .build();
  auto plan = toSingleNodePlan(logicalPlan);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A key spanning two relations on one side remains enforced when the chosen
// join order cannot orient it as a join key.
TEST_P(JoinTest, multiRelationJoinKey) {
  addTableWithStats("t", {"a", "b"}, 100);
  addTableWithStats("u", {"x", "y", "z"}, 100);
  addTableWithStats("v", {"k", "l", "m"}, 10);

  const auto query =
      "SELECT m "
      "FROM t "
      "JOIN u ON t.a = u.x "
      "JOIN v ON u.z = v.k AND t.b + u.y = v.l";
  SCOPED_TRACE(query);
  const auto plan = toSingleNodePlan(parseSelect(query));

  const auto matcher = matchScan("t")
                           .hashJoinInner(
                               matchScan("u").hashJoinInner(
                                   matchScan("v"), {.keys = {{"z = k"}}}),
                               {.keys = {{"a = x"}}})
                           .filter("l = b + y")
                           .project({"m"})
                           .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Join reordering preserves every equality in a composite join condition.
TEST_P(JoinTest, compositeKeyAboveLeftJoin) {
  addTableWithStats("t", {"a", "b", "c"}, 100);
  addTableWithStats("u", {"e"}, 100);
  addTableWithStats("w", {"i"}, 1);
  addTableWithStats("x", {"j", "k"}, 1);

  const auto query =
      "SELECT b "
      "FROM (t JOIN u ON t.a = u.e LEFT JOIN w ON t.c = w.i) "
      "JOIN x ON t.a = x.j AND t.b = x.k";
  SCOPED_TRACE(query);
  const auto plan = toSingleNodePlan(parseSelect(query));

  // TODO: Expect `b = k` as the only filter predicate; the preceding join
  // already guarantees `a = e`.
  const auto matcher =
      matchScan("t")
          .hashJoinInner(
              matchScan("u").hashJoinInner(
                  matchScan("x"), {.keys = {{"e = j"}}}),
              {.keys = {{"a = e"}}})
          .filter("a = e AND b = k")
          .hashJoinLeft(
              matchScan("w"), {.keys = std::vector<std::string>{"c = i"}})
          .build();
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

TEST_P(JoinTest, joinWithFilterOverLimit) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  auto ctx = makeContext();
  auto logicalPlan =
      lp::PlanBuilder(ctx)
          .tableScan("t")
          .limit(100)
          .filter("b > 50")
          .innerJoin(
              lp::PlanBuilder(ctx).tableScan("u").limit(50).filter("y < 100"),
              "a = x")
          .build();

  {
    auto plan = toSingleNodePlan(logicalPlan);
    auto matcher =
        matchScan("t")
            .finalLimit(0, 100)
            .filter("b > 50")
            .hashJoin(matchScan("u").finalLimit(0, 50).filter("y < 100"))
            .projectIf(useV2_, {"a", "b", "c", "a as x", "y", "z"})
            .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, joinWithTopNOnBothSides) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  auto ctx = makeContext();
  auto logicalPlan =
      lp::PlanBuilder(ctx)
          .tableScan("t")
          .orderBy({"b"})
          .limit(10)
          .innerJoin(
              lp::PlanBuilder(ctx).tableScan("u").orderBy({"y"}).limit(5),
              "a = x")
          .build();

  auto matcher = matchScan("t")
                     .topN(10)
                     .hashJoin(matchScan("u").topN(5), core::JoinType::kInner)
                     .projectIf(useV2_, {"a", "b", "a as x", "y"})
                     .build();

  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
}

TEST_P(JoinTest, outerJoinWithInnerJoin) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("v", ROW({"vx", "vy", "vz"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  {
    SCOPED_TRACE("left join with inner join on right");

    auto ctx = makeContext();
    auto logicalPlan = lp::PlanBuilder(ctx)
                           .tableScan("t")
                           .filter("b > 50")
                           .leftJoin(
                               lp::PlanBuilder(ctx).tableScan("u").join(
                                   lp::PlanBuilder(ctx).tableScan("v"),
                                   "x = vx",
                                   lp::JoinType::kInner),
                               "a = x")
                           .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        matchScan("t")
            .filter("b > 50")
            .hashJoinLeft(matchScan("u").hashJoinInner(matchScan("v")))
            .project({"a", "b", "c", "x", "y", "z", "x as vx", "vy", "vz"})
            .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("aggregation left join filter over inner join");

    auto ctx = makeContext();
    auto logicalPlan = lp::PlanBuilder(ctx)
                           .tableScan("t")
                           .filter("b > 50")
                           .aggregate({"a", "b"}, {"sum(c)"})
                           .leftJoin(
                               lp::PlanBuilder(ctx)
                                   .tableScan("u")
                                   .join(
                                       lp::PlanBuilder(ctx).tableScan("v"),
                                       "x = vx",
                                       lp::JoinType::kInner)
                                   .filter("not(x = vy)"),
                               "a = x")
                           .build();

    auto plan = toSingleNodePlan(logicalPlan);
    // V2 pushes the filter below the join and restores `vx` from the equal key
    // `x` after the outer join.
    auto matcher =
        matchScan("t")
            .filter()
            .aggregation()
            .hashJoinLeft(matchScan("u").hashJoinInner(matchScan("v").filter()))
            .project({"a", "b", "sum", "x", "y", "z", "x as vx", "vy", "vz"})
            .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// An inner join on a column of an outer join's null-padded side drops the
// padded rows. Below a window partitioned by that column, the outer join
// becomes inner: the padded rows form one partition, and the inner join
// drops all of it. The query returns the same rows either way, so only the plan
// shows it.
TEST_P(JoinTest, outerJoinReductionScope) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("v", ROW("p", BIGINT()));

  auto plan = toSingleNodePlan(
      "SELECT s.b, s.cnt FROM ("
      "  SELECT t.b, u.y, count(*) OVER (PARTITION BY u.y) AS cnt"
      "  FROM t LEFT JOIN u ON t.a = u.x) s "
      "JOIN v ON s.y = v.p");
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchScan("t")
          .hashJoinInner(matchScan("u"), {.keys = {{"a = x"}}})
          .window({"count(*) OVER (PARTITION BY y) as cnt"})
          .hashJoinInner(matchScan("v"), {.keys = {{"y = p"}}})
          .build());
}

TEST_P(JoinTest, coalesceJoinKeys) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW("t_k", BIGINT()));
  testConnector_->addTable("u", ROW("u_k", BIGINT()));

  for (const auto joinType : {
           core::JoinType::kInner,
           core::JoinType::kLeft,
           core::JoinType::kRight,
       }) {
    const auto expectedExpression = fmt::format(
        "{} + 1", joinType == core::JoinType::kRight ? "u_k" : "t_k");

    for (std::string_view operandList : {"u_k, t_k", "t_k, u_k"}) {
      const auto query = fmt::format(
          "SELECT coalesce({}) + 1 FROM t {} JOIN u ON t_k = u_k",
          operandList,
          core::JoinTypeName::toName(joinType));
      SCOPED_TRACE(query);
      const auto plan = toSingleNodePlan(query);

      AXIOM_ASSERT_PLAN_V2(
          plan,
          matchScan("t")
              .hashJoin(matchScan("u"), joinType, {.keys = {{"t_k = u_k"}}})
              .project({expectedExpression})
              .build());
    }
  }

  {
    // Both operand orders use one expression for the available full-join key.
    const auto query =
        "SELECT coalesce(t_k, u_k) + 1, coalesce(u_k, t_k) + 2 "
        "FROM t FULL JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinFull(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .project({"coalesce(t_k, u_k) + 1", "coalesce(t_k, u_k) + 2"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k + 1, u_k), coalesce(u_k, t_k + 1) "
        "FROM t FULL JOIN u ON t_k + 1 = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .project({"t_k", "t_k + 1 as joined_t_k"})
            .hashJoinFull(matchScan("u"), {.keys = {{"joined_t_k = u_k"}}})
            .project({"coalesce(u_k, t_k + 1)", "coalesce(u_k, t_k + 1)"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(coalesce(coalesce(t_k, u_k), u_k), u_k) "
        "FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT sum(coalesce(t_k, u_k)) FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .singleAggregation({}, {"sum(t_k)"})
            .build());
  }

  {
    const auto query =
        "SELECT approx_non_null_count(coalesce(t_k, u_k)) "
        "FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .singleAggregation({}, {"count(t_k)"})
            .build());
  }

  {
    const auto query =
        "SELECT t_k FROM t, u "
        "WHERE t_k = u_k AND coalesce(t_k, u_k) > 0";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoin(
                matchScan("u"),
                core::JoinType::kInner,
                {.keys = {{"t_k = u_k"}}, .filter = "t_k > 0"})
            .build());
  }
}

// Keeps COALESCE when a null-padded key expression does not return NULL on
// NULL input.
TEST_P(JoinTest, coalesceNullBehavior) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW("t_k", BIGINT()));
  testConnector_->addTable("u", ROW("u_k", BIGINT()));

  {
    // On an unmatched row, coalesce(u_k, 0) is 0. Replacing the outer
    // COALESCE with t_k would change that 0 to NULL.
    const auto query =
        "SELECT coalesce(t_k, coalesce(u_k, 0)) "
        "FROM t LEFT JOIN u ON t_k = coalesce(u_k, 0)";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project({"u_k", "coalesce(u_k, 0) as joined_u_k"})
            .hashJoinRight(matchScan("t"), {.keys = {{"joined_u_k = t_k"}}})
            .project({"coalesce(t_k, coalesce(u_k, 0))"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, coalesce(u_k, 0)) "
        "FROM t INNER JOIN u ON t_k = coalesce(u_k, 0)";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project({"u_k", "coalesce(u_k, 0) as joined_u_k"})
            .hashJoinInner(matchScan("t"), {.keys = {{"joined_u_k = t_k"}}})
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, coalesce(u_k, 0)), coalesce(coalesce(u_k, 0), t_k) "
        "FROM t FULL JOIN u ON t_k = coalesce(u_k, 0)";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinFull(
                matchScan("u").project(
                    {"u_k", "coalesce(u_k, 0) as joined_u_k"}),
                {.keys = {{"t_k = joined_u_k"}}})
            .project(
                {"coalesce(t_k, coalesce(u_k, 0))",
                 "coalesce(coalesce(u_k, 0), t_k)"})
            .build());
  }
}

TEST_P(JoinTest, coalescePropagation) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW("t_k", BIGINT()));
  testConnector_->addTable("u", ROW("u_k", BIGINT()));
  testConnector_->addTable("v", ROW("k", BIGINT()));

  {
    // A row-count barrier preserves the join-key identity for expressions
    // above.
    const auto query =
        "SELECT coalesce(t_k, u_k) FROM ("
        "  SELECT t_k, u_k "
        "  FROM t LEFT JOIN u ON t_k = u_k "
        "  LIMIT 10"
        ")";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .finalLimit(0, 10)
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k) "
        "FROM t LEFT JOIN u ON t_k = u_k "
        "ORDER BY t_k LIMIT 10";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .topN(10, {"t_k"})
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k), sum(u_k) OVER (PARTITION BY t_k) AS s "
        "FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .window({"sum(u_k) OVER (PARTITION BY t_k) as s"})
            .project({"t_k", "s"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k) "
        "FROM t LEFT JOIN u ON t_k = u_k "
        "CROSS JOIN UNNEST(ARRAY[t_k]) AS v(k)";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .project({"t_k", "u_k", "array[t_k] as arr"})
            .unnest({"t_k", "u_k"}, {"arr"})
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k), "
        "  (SELECT k FROM v WHERE k = t_k LIMIT 2) "
        "FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    const auto expectedPlan =
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .assignUniqueId("row_id")
            .hashJoinLeft(matchScan("v"), {.keys = {{"t_k = k"}}})
            .rowNumber({"row_id"}, 2)
            .enforceDistinct({"row_id"})
            .project({"t_k", "k"})
            .build();
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(logicalPlan), expectedPlan);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), expectedPlan);
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k), "
        "  (SELECT k FROM v WHERE k = t_k ORDER BY k LIMIT 2) "
        "FROM t LEFT JOIN u ON t_k = u_k";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    const auto expectedPlan =
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .assignUniqueId("row_id")
            .hashJoinLeft(matchScan("v"), {.keys = {{"t_k = k"}}})
            .topNRowNumber({"row_id"}, {"k"}, 2, /*rankColumn=*/false)
            .enforceDistinct({"row_id"})
            .project({"t_k", "k"})
            .build();
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(logicalPlan), expectedPlan);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), expectedPlan);
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k) "
        "FROM t LEFT JOIN u ON t_k = u_k "
        "GROUP BY t_k, u_k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .singleAggregation({"t_k", "u_k"}, {})
            .project({"t_k"})
            .build());
  }

  {
    const auto query =
        "SELECT coalesce(t_k, u_k) "
        "FROM t LEFT JOIN u ON t_k = u_k "
        "GROUP BY ROLLUP(u_k, t_k)";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .groupId({{"u_k", "t_k"}, {"u_k"}, {}}, {}, "group_id")
            .singleAggregation({"u_k", "t_k", "group_id"}, {})
            .project({"coalesce(t_k, u_k)"})
            .build());
  }

  {
    // Join-key identities compose through a chain of joins.
    const auto query =
        "SELECT coalesce(coalesce(t_k, u_k), k) "
        "FROM t "
        "LEFT JOIN u ON t_k = u_k "
        "LEFT JOIN v ON coalesce(t_k, u_k) = k";
    SCOPED_TRACE(query);
    const auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .hashJoinLeft(matchScan("v"), {.keys = {{"t_k = k"}}})
            .project({"t_k"})
            .build());
  }
}

TEST_P(JoinTest, nestedOuterJoins) {
  auto sql =
      "SELECT r2.r_name "
      "FROM nation n "
      "   FULL OUTER JOIN region r1 ON n.n_regionkey = r1.r_regionkey "
      "   RIGHT OUTER JOIN region r2 ON n.n_regionkey = r2.r_regionkey "
      "GROUP BY 1";

  auto plan = toSingleNodePlan(sql);

  auto matcher = matchScan("nation")
                     .hashJoin(matchScan("region"), core::JoinType::kFull)
                     .hashJoin(matchScan("region"), core::JoinType::kRight)
                     .aggregation()
                     .project()
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(JoinTest, joinWithComputedKeys) {
  auto sql =
      "SELECT count(1) FROM nation n RIGHT JOIN region ON coalesce(n_regionkey, 1) = r_regionkey";

  auto logicalPlan = parseSelect(sql);
  {
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("nation")
                       .project({"coalesce(n_regionkey, 1)"})
                       .hashJoin(matchScan("region"), core::JoinType::kRight)
                       .aggregation()
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto distributedPlan = planVelox(logicalPlan);

    auto rightSideMatcher = matchScan("region").shuffle({"r_regionkey"});

    // The shuffle carries the computed key alone.
    auto matcher =
        matchScan("nation")
            .project({"coalesce(n_regionkey, 1) AS k"})
            .shuffle({"k"})
            .hashJoinRight(rightSideMatcher, {.keys = {{"k = r_regionkey"}}})
            .partialAggregation({}, {"count(1) AS c"})
            .gather()
            .localGather()
            .finalAggregation({}, {"count(c)"})
            .build();

    AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan.plan, matcher);
  }

  // A broadcast build carries its computed key alone.
  {
    SCOPED_TRACE("Broadcast build");
    const auto broadcastBuild = parseSelect(
        "SELECT n_name "
        "FROM nation JOIN region ON n_regionkey = coalesce(r_regionkey, 1)");

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(broadcastBuild),
        matchScan("nation")
            .hashJoinInner(
                matchScan("region").project({"coalesce(r_regionkey, 1) AS k"}),
                {.keys = {{"n_regionkey = k"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(broadcastBuild).plan,
        matchScan("nation")
            .hashJoinInner(
                matchScan("region")
                    .project({"coalesce(r_regionkey, 1) AS k"})
                    .broadcast(),
                {.keys = {{"n_regionkey = k"}}})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("Left join above a join on a computed key");
    addTableWithStats("t", {"t_k"}, 10'000);
    addTableWithStats("u", {"u_k"}, 1'000);
    addTableWithStats("v", {"k"}, 100);
    optimizerOptions_.broadcastSizeLimit = 1;

    const auto logicalPlan = parseSelect(
        "SELECT u_k, k "
        "FROM (t JOIN u ON coalesce(t_k, 0) = u_k) "
        "LEFT JOIN v ON coalesce(u_k, 0) = k");

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"coalesce(t_k, 0) AS key"})
            .hashJoinInner(matchScan("u"), {.keys = {{"key = u_k"}}})
            .hashJoinLeft(matchScan("v"), {.keys = {{"u_k = k"}}})
            .build());

    // The inner join's output is partitioned on 'key', which equals 'u_k', so
    // the left join reads it without a shuffle.
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("t")
            .project({"coalesce(t_k, 0) AS key"})
            .shuffle({"key"})
            .hashJoinInner(
                matchScan("u").shuffle({"u_k"}), {.keys = {{"key = u_k"}}})
            .hashJoinLeft(
                matchScan("v").shuffle({"k"}), {.keys = {{"u_k = k"}}})
            .gather()
            .build());
  }
}

TEST_P(JoinTest, broadcastSizeLimitGatesBroadcast) {
  testConnector_->addTable("probe", ROW({"p_key", "p_data"}, BIGINT()))
      ->setStats(100'000, {{"p_key", {.numDistinct = 100'000}}});
  testConnector_
      ->addTable(
          "build",
          ROW({"b_key", "b_narrow", "b_medium", "b_wide"},
              {BIGINT(), VARCHAR(), VARCHAR(), VARCHAR()}))
      ->setStats(
          1'000,
          {{"b_key", {.numDistinct = 1'000}},
           {"b_medium", {.avgSizeInBytes = 500}},
           {"b_wide", {.avgSizeInBytes = 200'000}}});

  auto planJoin = [&](std::string_view buildColumn) {
    auto query = fmt::format(
        "SELECT p_key, {} FROM probe JOIN build ON p_key = b_key", buildColumn);
    return planVelox(
               parseSelect(query),
               {.maxRemotePartitions = 4, .maxLocalPartitions = 1})
        .plan;
  };

  // The 1000-row build of `b_narrow` (~24KB) is well under the default 100MB
  // limit, so it is broadcast rather than hash-partitioned.
  {
    auto matcher = matchScan("probe")
                       .hashJoinInner(matchScan("build").broadcast())
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planJoin("b_narrow"), matcher);
  }

  // `b_wide` values average 200KB, so the 1000 `build` rows are ~200MB, over
  // the default limit. The 100K `probe` keys (~800KB) are broadcast instead.
  {
    auto matcher = matchScan("build")
                       .hashJoinInner(matchScan("probe").broadcast())
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planJoin("b_wide"), matcher);
  }

  // Lowering the limit below the build size makes it ineligible for broadcast,
  // so both sides are hash-partitioned on the join key.
  {
    optimizerOptions_.broadcastSizeLimit = 1024;
    auto matcher = matchScan("probe")
                       .shuffle({"p_key"})
                       .hashJoinInner(matchScan("build").shuffle({"b_key"}))
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planJoin("b_narrow"), matcher);
  }

  // Under the written join order, an inner join of unpartitioned inputs
  // broadcasts its build whenever the build fits the limit. The 1000-row build
  // of `b_medium` (~500KB) is hash-partitioned under 64KB and broadcast under
  // 1MB.
  optimizerOptions_.syntacticJoinOrder = true;
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT p_key, b_medium FROM probe JOIN build ON p_key = b_key"),
      matchScan("probe")
          .hashJoinInner(matchScan("build"), {.keys = {{"p_key = b_key"}}})
          .build());
  {
    SCOPED_TRACE("written order, build over the limit");
    optimizerOptions_.broadcastSizeLimit = 64 << 10;
    auto matcher = matchScan("probe")
                       .shuffle({"p_key"})
                       .hashJoinInner(matchScan("build").shuffle({"b_key"}))
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planJoin("b_medium"), matcher);
  }

  {
    SCOPED_TRACE("written order, build within the limit");
    optimizerOptions_.broadcastSizeLimit = 1 << 20;
    auto matcher = matchScan("probe")
                       .hashJoinInner(matchScan("build").broadcast())
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planJoin("b_medium"), matcher);
  }
}

TEST_P(JoinTest, crossJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("v", ROW({"n", "m"}, BIGINT()));

  {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder{ctx}.from({"t", "u"}).project({"a + x"}).build();

    auto matcher = matchScan("t")
                       .nestedLoopJoin(matchScan("u"))
                       .project({"a + x"})
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder{ctx}.from({"t", "u"}).filter("a > x").build();

    // V2 is better: it evaluates the predicate as the join filter and avoids a
    // separate Filter node.
    auto matcher =
        matchScan("t")
            .nestedLoopJoinInner(matchScan("u"), useV2_ ? "a > x" : "")
            .filterIf(!useV2_, "a > x")
            .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto ctx = makeContext();
    auto logicalPlan = lp::PlanBuilder{ctx}
                           .from({"t", "u"})
                           .aggregate({}, {"count(1)"})
                           .build();

    auto matcher =
        matchScan("t").nestedLoopJoin(matchScan("u")).aggregation().build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto logicalPlan = parseSelect("SELECT * FROM t, u, v WHERE a = x");

    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"))
                       .nestedLoopJoin(matchScan("v"))
                       .projectIf(useV2_, {"a", "b", "a as x", "y", "n", "m"})
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto ctx = makeContext();
    auto logicalPlan = parseSelect("SELECT * FROM t, (SELECT count(*) FROM u)");

    auto matcher =
        matchScan("t").nestedLoopJoin(matchScan("u").aggregation()).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto logicalPlan = parseSelect(
        "SELECT s FROM (SELECT a, sum(b) AS s FROM t GROUP BY a), (SELECT 1)");

    auto matcher = matchScan("t").aggregation().project({"s"}).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Cross join with a subquery that looks like single-row, but may not be. The
  // subquery is not ignored.
  {
    auto ctx = makeContext();
    auto logicalPlan =
        parseSelect("SELECT a FROM t, (SELECT * FROM u LIMIT 1)");

    auto matcher =
        matchScan("t").nestedLoopJoin(matchScan("u").limit()).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }
}

// In cost-based order, the single-row input of an inner join without keys goes
// on the build side before estimates are compared. When cross products combine
// planned components, the components of at most one row join each other first.
// Their one row joins as soon as a condition connects it to the rows so far,
// and last otherwise. The other components keep their size order. With a
// non-deterministic condition pending, the single-row components join last,
// one at a time.
TEST_P(JoinTest, singleRowBuild) {
  optimizerOptions_.sampleJoins = false;
  using core::JoinType;
  addTableWithStats("t", {"a", "b"}, 1'000);
  addTableWithStats("u", {"a"}, 1, {{"a", 1}});
  addTableWithStats("v", {"a"}, 1, {{"a", 1}});
  addTableWithStats("r", {"a", "b"}, 1'000);
  testConnector_->addTable("d", ROW({"a", "b"}, BIGINT()));
  auto definition =
      connector::TableDefinition::create(ROW({"a", "b", "d"}, BIGINT()), {});
  definition.primaryKey = {"a"};
  testConnector_->addTable("w", std::move(definition))
      ->setStats(10, {{"a", {.numDistinct = 1}}, {"b", {.numDistinct = 10}}});

  // The component {l, r}: u joined with v, each estimated at one row.
  auto pair = [] {
    return matchScan("u").aliases({"ua"}).hashJoinInner(
        matchScan("v").aliases({"va"}), {.keys = {{"ua = va"}}});
  };
  auto count = [] {
    return matchScan("t").singleAggregation({}, {"count(*) as c"});
  };
  auto max = [] {
    return matchScan("t").aliases({"tb"}).singleAggregation(
        {}, {"max(tb) as m"});
  };

  {
    SCOPED_TRACE("first combine");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(
            "SELECT s.c, l.a "
            "FROM (SELECT count(*) AS c FROM t) s "
            "CROSS JOIN u l "
            "JOIN v r ON l.a = r.a"),
        pair()
            .nestedLoopJoin(count(), JoinType::kInner, "")
            .project({"c", "ua"})
            .build());
  }

  {
    SCOPED_TRACE("two single-row components");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT s.c, q.m, l.a "
            "FROM (SELECT count(*) AS c FROM t) s "
            "CROSS JOIN (SELECT max(b) AS m FROM t) q "
            "CROSS JOIN u l "
            "JOIN v r ON l.a = r.a"),
        pair()
            .nestedLoopJoin(
                count().nestedLoopJoin(max(), JoinType::kInner, ""),
                JoinType::kInner,
                "")
            .project({"c", "m", "ua"})
            .build());
  }

  {
    SCOPED_TRACE("condition between two single-row components");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT s.c, q.m, l.a "
            "FROM (SELECT count(*) AS c FROM t) s "
            "CROSS JOIN u l "
            "JOIN ("
            "  (SELECT max(b) AS m FROM t) q "
            "  CROSS JOIN v r"
            ") ON l.a = r.a AND s.c < q.m"),
        pair()
            .nestedLoopJoin(
                count().nestedLoopJoin(max(), JoinType::kInner, "c < m"),
                JoinType::kInner,
                "")
            .project({"c", "m", "ua"})
            .build());
  }

  {
    SCOPED_TRACE("two single-row inputs, one of unknown size");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(
            "SELECT s.c, q.v "
            "FROM (SELECT sum(b) AS c FROM t) s "
            "CROSS JOIN (SELECT array_agg(b) AS v FROM t) q "
            "JOIN (SELECT max(b) AS c FROM t) z ON s.c = z.c"),
        matchScan("t")
            .singleAggregation({}, {"sum(b) as c"})
            .hashJoinInner(
                matchScan("t").aliases({"zb"}).singleAggregation(
                    {}, {"max(zb) as zc"}),
                {.keys = {{"c = zc"}}})
            .nestedLoopJoin(
                matchScan("t").aliases({"qb"}).singleAggregation(
                    {}, {"array_agg(qb) as v"}),
                JoinType::kInner,
                "")
            .build());
  }

  {
    SCOPED_TRACE("unknown size");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(
            "SELECT s.v, l.a "
            "FROM (SELECT array_agg(b) AS v FROM t) s "
            "CROSS JOIN u l "
            "JOIN v r ON l.a = r.a"),
        pair()
            .nestedLoopJoin(
                matchScan("t").singleAggregation({}, {"array_agg(b) as v"}),
                JoinType::kInner,
                "")
            .project({"v", "ua"})
            .build());
  }

  {
    SCOPED_TRACE("single-row scan estimated at 10 rows");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT s.b, l.a "
            "FROM (SELECT b FROM w WHERE a = 1) s "
            "CROSS JOIN u l "
            "JOIN v r ON l.a = r.a"),
        pair()
            .nestedLoopJoin(
                matchScan("w").filter("a = 1").project({"b"}),
                JoinType::kInner,
                "")
            .project({"b", "ua"})
            .build());
  }

  {
    SCOPED_TRACE("condition on a single row before an unrelated component");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT count(*) "
            "FROM (SELECT max(b) AS m FROM t) s "
            "CROSS JOIN w "
            "CROSS JOIN t x "
            "JOIN t y ON x.a = y.a AND y.b > s.m"),
        matchScan("t")
            .aliases({"ya", "yb"})
            .hashJoinInner(
                matchScan("t").aliases({"xa"}), {.keys = {{"ya = xa"}}})
            .nestedLoopJoin(
                matchScan("t").singleAggregation({}, {"max(b) as m"}),
                JoinType::kInner,
                "m < yb")
            .nestedLoopJoin(matchScan("w"), JoinType::kInner, "")
            .singleAggregation({}, {"count(*)"})
            .build());
  }

  {
    SCOPED_TRACE("multi-row components keep the size order");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT count(*) "
            "FROM w "
            "CROSS JOIN u l "
            "JOIN (t CROSS JOIN v r) ON l.a = r.a AND t.b > l.a"),
        matchScan("t")
            .aliases({"tb"})
            .nestedLoopJoin(matchScan("w"), JoinType::kInner, "")
            .nestedLoopJoin(pair(), JoinType::kInner, "ua < tb")
            .singleAggregation({}, {"count(*)"})
            .build());
  }

  {
    SCOPED_TRACE("single row estimated larger than the probe");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(
            "SELECT r.a, s.c1, s.c2, s.c3, s.c4 "
            "FROM r "
            "CROSS JOIN ("
            "  SELECT count(*) AS c1, sum(a) AS c2, max(a) AS c3, min(a) AS c4 "
            "  FROM t"
            ") s "
            "WHERE r.b = 150"),
        matchScan("r")
            .filter("b = 150")
            .project({"a"})
            .nestedLoopJoin(
                matchScan("t").aliases({"ta"}).singleAggregation(
                    {},
                    {"count(*) as c1",
                     "sum(ta) as c2",
                     "max(ta) as c3",
                     "min(ta) as c4"}),
                JoinType::kInner,
                "")
            .build());
  }
}

// A non-deterministic join condition runs on the rows of the join it is written
// on, so that join keeps its place and its inputs.
TEST_P(JoinTest, nonDeterministicJoinCondition) {
  using core::JoinType;
  addTableWithStats("t", {"a", "b"}, 1'000);
  addTableWithStats("u", {"a"}, 1, {{"a", 1}});
  addTableWithStats("v", {"a"}, 1, {{"a", 1}});

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(
          "SELECT s.c, q.m, l.a "
          "FROM (SELECT count(*) AS c FROM t) s "
          "CROSS JOIN u l "
          "JOIN ("
          "  (SELECT max(b) AS m FROM t) q "
          "  CROSS JOIN v r"
          ") ON l.a = r.a AND s.c < rand(q.m)"),
      matchScan("u")
          .aliases({"ua"})
          .nestedLoopJoin(
              matchScan("t").singleAggregation({}, {"count(*) as c"}),
              JoinType::kInner,
              "")
          .hashJoinInner(
              matchScan("v").aliases({"va"}).nestedLoopJoin(
                  matchScan("t").aliases({"tb"}).singleAggregation(
                      {}, {"max(tb) as m"}),
                  JoinType::kInner,
                  ""),
              {.keys = {{"ua = va"}}, .filter = "c < rand(m)"})
          .project({"c", "m", "ua"})
          .build());
}

TEST_P(JoinTest, unusedSingleRowAggregateCrossJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT a FROM t, (SELECT count(*) FROM u)");

  auto plan = toSingleNodePlan(logicalPlan);
  AXIOM_ASSERT_PLAN(plan, matchScan("t").build());

  ASSERT_NO_THROW(planVelox(logicalPlan));
}

TEST_P(JoinTest, leftCrossJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    auto logicalPlan = parseSelect(
        "SELECT * FROM t LEFT JOIN (SELECT count(*) FROM u) ON 1 = 1");

    auto matcher =
        matchScan("t").nestedLoopJoinLeft(matchScan("u").aggregation()).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto logicalPlan = parseSelect(
        "SELECT * FROM (SELECT count(*) FROM t) LEFT JOIN (SELECT count(*) FROM u) ON 1 = 1");

    auto matcher = matchScan("t")
                       .aggregation()
                       .nestedLoopJoinLeft(matchScan("u").aggregation())
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  {
    auto logicalPlan = parseSelect(
        "SELECT a FROM t LEFT JOIN u ON 1 = 1 WHERE coalesce(x, 1) > 0");

    auto matcher = matchScan("t")
                       .nestedLoopJoinLeft(matchScan("u"))
                       .filter()
                       .project()
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);

    ASSERT_NO_THROW(planVelox(logicalPlan));
  }

  // Verify projection optimization on build side of cross join.
  // Only 'x' and 'y + 1 as z' are needed from build (not 'y').
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON coalesce(a, x) > 0";
    SCOPED_TRACE(query);

    auto logicalPlan = parseSelect(query);

    // V2 is better: it preserves the requested output directly and eliminates
    // an identity Project above the join.
    auto matcher = matchScan("t")
                       .nestedLoopJoinLeft(
                           matchScan("u").project({"x", "y + 1 as z"}),
                           "coalesce(a, x) > 0")
                       .projectIf(!useV2_, {"a", "b", "x", "z"})
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, rightJoin) {
  // Make t small and u large so optimizer swaps sides and uses right hash join.
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(
          100, {{"a", {.numDistinct = 100}}, {"b", {.numDistinct = 50}}});

  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 100}}});

  // Only 'x' and 'y + 1 as z' should be projected from the subquery (not 'y').
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x";
    SCOPED_TRACE(query);

    auto logicalPlan = parseSelect(query);

    // V2 is better: it eliminates an identity Project above the right join.
    auto matcher = matchScan("u")
                       .project({"x", "y + 1 as z"})
                       .hashJoin(matchScan("t"), core::JoinType::kRight)
                       .projectIf(!useV2_, {"a", "b", "x", "z"})
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, rightJoinPartitioning) {
  addTableWithStats("t", {"a"}, 10'000);
  addTableWithStats("u", {"b"}, 100);
  addTableWithStats("v", {"c", "d"}, 10);
  optimizerOptions_.broadcastSizeLimit = 1;

  const auto logicalPlan = parseSelect(
      "SELECT * "
      "FROM t RIGHT JOIN u ON a = b "
      "LEFT JOIN v ON b = c AND (a IS NULL OR a < d)");

  // The extra predicate reads 'a' from the first join, forcing the left join
  // to remain above the right join. The parent can then consume the right
  // join's preserved-key partitioning.
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .hashJoinRight(matchScan("u"), {.keys = {{"a = b"}}})
          .hashJoinLeft(
              matchScan("v"),
              {.keys = {{"b = c"}}, .filter = "is_null(a) OR a < d"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .shuffle({"a"})
          .hashJoinRight(matchScan("u").shuffle({"b"}), {.keys = {{"a = b"}}})
          .hashJoinLeft(
              matchScan("v").shuffle({"c"}),
              {.keys = {{"b = c"}}, .filter = "is_null(a) OR a < d"})
          .gather()
          .build());
}

TEST_P(JoinTest, joinKeepsPartitioningOffer) {
  addTableWithStats("t", {"a", "b"}, 10'000);
  addTableWithStats("u", {"x"}, 100);
  addTableWithStats("v", {"k", "l"}, 10);
  optimizerOptions_.broadcastSizeLimit = 1;

  const auto query =
      "SELECT * FROM t LEFT JOIN u ON a = x "
      "LEFT JOIN v ON a = k AND b = l";
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .hashJoinLeft(matchScan("u"), {.keys = {{"a = x"}}})
          .hashJoinLeft(matchScan("v"), {.keys = {{"a = k", "b = l"}}})
          .build());

  // The first join offers hash(a) to the wider parent join. Keeping it and
  // shuffling only v on k dominates shuffling both sides on (a, b) and (k, l)
  // under the current cost model.
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .shuffle({"a"})
          .hashJoinLeft(matchScan("u").shuffle({"x"}), {.keys = {{"a = x"}}})
          .hashJoinLeft(
              matchScan("v").shuffle({"k"}), {.keys = {{"a = k", "b = l"}}})
          .gather()
          .build());
}

TEST_P(JoinTest, joinReusesSubsetPartitioning) {
  addTableWithStats("t", {"a", "b"}, 10'000);
  addTableWithStats("u", {"x"}, 100);
  addTableWithStats("v", {"k", "l"}, 10);
  addTableWithStats("w", {"m"}, 5);
  optimizerOptions_.broadcastSizeLimit = 1;

  // DPhyp reuses partitioning from either side of a wider join. These LEFT
  // joins form one costable cluster; the fallback planner is not involved.

  {
    const auto query =
        "SELECT t.a FROM (t LEFT JOIN u ON a = x) "
        "LEFT JOIN (v LEFT JOIN w ON k = m) ON a = k AND b = l";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"a = x"}}})
            .hashJoinLeft(
                matchScan("v").hashJoinLeft(
                    matchScan("w"), {.keys = {{"k = m"}}}),
                {.keys = {{"a = k", "b = l"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("t")
            .shuffle({"a"})
            .hashJoinLeft(matchScan("u").shuffle({"x"}), {.keys = {{"a = x"}}})
            .hashJoinLeft(
                matchScan("v").shuffle({"k"}).hashJoinLeft(
                    matchScan("w").shuffle({"m"}), {.keys = {{"k = m"}}}),
                {.keys = {{"a = k", "b = l"}}})
            .gather()
            .build());
  }

  {
    const auto query =
        "SELECT t.a FROM (t LEFT JOIN u ON a = x) "
        "LEFT JOIN (v LEFT JOIN w ON l = m) ON a = k AND b = l";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .hashJoinLeft(matchScan("u"), {.keys = {{"a = x"}}})
            .hashJoinLeft(
                matchScan("v").hashJoinLeft(
                    matchScan("w"), {.keys = {{"l = m"}}}),
                {.keys = {{"a = k", "b = l"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("t")
            .shuffle({"a"})
            .hashJoinLeft(matchScan("u").shuffle({"x"}), {.keys = {{"a = x"}}})
            .hashJoinLeft(
                matchScan("v")
                    .shuffle({"l"})
                    .hashJoinLeft(
                        matchScan("w").shuffle({"m"}), {.keys = {{"l = m"}}})
                    .shuffle({"k"}),
                {.keys = {{"a = k", "b = l"}}})
            .gather()
            .build());
  }
}

TEST_P(JoinTest, nullAwareJoinUsesReplicatingShuffle) {
  addTableWithStats("t", {"a"}, 10'000);
  addTableWithStats("u", {"x"}, 1'000);
  addTableWithStats("v", {"k"}, 100);
  optimizerOptions_.broadcastSizeLimit = 1;

  const auto query =
      "SELECT t.a FROM (t JOIN u ON a = x) "
      "WHERE a NOT IN (SELECT k FROM v)";
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .hashJoinInner(matchScan("u"), {.keys = {{"a = x"}}})
          .hashJoinAnti(
              matchScan("v"), {.nullAware = true, .keys = {{"a = k"}}})
          .build());

  // The ordinary join already produces hash(a), but the null-aware join still
  // repartitions its existence side with null replication.
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .shuffle({"a"})
          .hashJoinInner(matchScan("u").shuffle({"x"}), {.keys = {{"a = x"}}})
          .hashJoinAnti(
              matchScan("v").partialAggregation({"k"}, {}).shuffle(
                  {"k"}, /*replicateNullsAndAny=*/true),
              {.nullAware = true, .keys = {{"a = k"}}})
          .gather()
          .build());
}

// The existence side of a semi or anti join drops its duplicate rows before it
// crosses an exchange, unless its rows are unique or the join reads a
// nondeterministic expression.
TEST_P(JoinTest, existenceSidePartialAggregation) {
  addTableWithStats("t", {"a", "b"}, 10'000);
  addTableWithStats("u", {"x", "y"}, 100'000, {{"x", 1'000}, {"y", 10}});
  testConnector_->addTable("w", ROW("z", BIGINT()))->setStats(1'000, {});
  optimizerOptions_.broadcastSizeLimit = 1;

  {
    const std::string query = "SELECT a FROM t WHERE a IN (SELECT x FROM u)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("u")
            .hashJoinRightSemiFilter(matchScan("t"), {.keys = {{"x = a"}}})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .partialAggregation({"x"}, {})
            .shuffle({"x"})
            .hashJoinRightSemiFilter(
                matchScan("t").shuffle({"a"}), {.keys = {{"x = a"}}})
            .gather()
            .build());
  }
  {
    const std::string query =
        "SELECT a FROM t WHERE a NOT IN (SELECT x FROM u)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("u")
            .hashJoinRightSemiProject(
                matchScan("t"), {.nullAware = true, .keys = {{"x = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .partialAggregation({"x"}, {})
            .shuffle({"x"}, /*replicateNullsAndAny=*/true)
            .hashJoinRightSemiProject(
                matchScan("t").shuffle({"a"}),
                {.nullAware = true, .keys = {{"x = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .gather()
            .build());
  }
  {
    const std::string query =
        "SELECT a FROM t "
        "WHERE EXISTS (SELECT 1 FROM u WHERE x = a AND y > b)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("u")
            .hashJoinRightSemiFilter(
                matchScan("t"), {.keys = {{"x = a"}}, .filter = "b < y"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .partialAggregation({"x", "y"}, {})
            .shuffle({"x"})
            .hashJoinRightSemiFilter(
                matchScan("t").shuffle({"a"}),
                {.keys = {{"x = a"}}, .filter = "b < y"})
            .gather()
            .build());
  }
  {
    const std::string query =
        "SELECT a FROM t "
        "WHERE NOT EXISTS (SELECT 1 FROM u WHERE x = a)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("u")
            .hashJoinRightSemiProject(matchScan("t"), {.keys = {{"x = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .partialAggregation({"x"}, {})
            .shuffle({"x"})
            .hashJoinRightSemiProject(
                matchScan("t").shuffle({"a"}), {.keys = {{"x = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .gather()
            .build());
  }
  if (useV2_) {
    const std::string query =
        "SELECT a FROM t "
        "WHERE EXISTS (SELECT 1 FROM u WHERE x = a AND y > b * rand())";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .project()
            .hashJoinLeftSemiFilter(matchScan("u"))
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("t")
            .project()
            .shuffle({"a"})
            .hashJoinLeftSemiFilter(matchScan("u").shuffle({"x"}))
            .gather()
            .build());
  }
  {
    const std::string query =
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM "
        "(SELECT x, max(y) AS m FROM u GROUP BY x) "
        "WHERE m = a AND x > b)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeftSemiFilter(
                matchScan("u").singleAggregation({"x"}, {"max(y)"}),
                {.keys = {{"a = m"}}, .filter = "b < x"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinLeftSemiFilter(
                matchScan("u")
                    .distributedAggregation({"x"}, {"max(y)"})
                    .shuffle({"m"}),
                {.keys = {{"a = m"}}, .filter = "b < x"})
            .gather()
            .build());
  }
  {
    const std::string query = "SELECT a FROM t WHERE a IN (SELECT x FROM u)";
    SCOPED_TRACE(query);
    optimizerOptions_.syntacticJoinOrder = true;
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeftSemiFilter(matchScan("u"), {.keys = {{"a = x"}}})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinLeftSemiFilter(
                matchScan("u").partialAggregation({"x"}, {}).shuffle({"x"}),
                {.keys = {{"a = x"}}})
            .gather()
            .build());
  }
  {
    const std::string query = "SELECT a FROM t WHERE a IN (SELECT z FROM w)";
    SCOPED_TRACE(query);
    optimizerOptions_.broadcastSizeLimit =
        OptimizerOptions::kBroadcastSizeLimitDefaultBytes;
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinLeftSemiFilter(matchScan("w"), {.keys = {{"a = z"}}})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("t")
            .hashJoinLeftSemiFilter(
                matchScan("w").partialAggregation({"z"}, {}).broadcast(),
                {.keys = {{"a = z"}}})
            .gather()
            .build());
  }
}

TEST_P(JoinTest, syntacticJoinAlignsPartitioning) {
  addTableWithStats("sp_t", {"a", "p"}, 10'000);
  addTableWithStats("sp_u", {"b"}, 1'000);
  addTableWithStats("sp_v", {"c", "q"}, 100);
  addTableWithStats("sp_x", {"d"}, 10);
  optimizerOptions_.syntacticJoinOrder = true;
  optimizerOptions_.broadcastSizeLimit = 0;

  // Syntactic planning aligns one side to the other's reusable subset or
  // permutation of the parent join keys.
  {
    const auto query =
        "SELECT sp_t.a "
        "FROM (sp_t JOIN sp_u ON a = b) "
        "JOIN (sp_v JOIN sp_x ON c = d) ON a = c";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("sp_t")
            .hashJoinInner(matchScan("sp_u"), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_v").hashJoinInner(
                    matchScan("sp_x"), {.keys = {{"c = d"}}}),
                {.keys = {{"a = c"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("sp_t")
            .shuffle({"a"})
            .hashJoinInner(
                matchScan("sp_u").shuffle({"b"}), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_v").shuffle({"c"}).hashJoinInner(
                    matchScan("sp_x").shuffle({"d"}), {.keys = {{"c = d"}}}),
                {.keys = {{"a = c"}}})
            .gather()
            .build());
  }

  {
    const auto query =
        "SELECT sp_t.a "
        "FROM (sp_t JOIN sp_u ON a = b) "
        "JOIN (sp_v JOIN sp_x ON q = d) ON a = c AND p = q";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("sp_t")
            .hashJoinInner(matchScan("sp_u"), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_v").hashJoinInner(
                    matchScan("sp_x"), {.keys = {{"q = d"}}}),
                {.keys = {{"a = c", "p = q"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("sp_t")
            .shuffle({"a"})
            .hashJoinInner(
                matchScan("sp_u").shuffle({"b"}), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_v")
                    .shuffle({"q"})
                    .hashJoinInner(
                        matchScan("sp_x").shuffle({"d"}), {.keys = {{"q = d"}}})
                    .shuffle({"c"}),
                {.keys = {{"a = c", "p = q"}}})
            .gather()
            .build());
  }

  // The side moved onto the other's partitioning computes its key below the
  // shuffle, and the shuffle carries that key alone.
  {
    SCOPED_TRACE("Computed key on the moved side");
    const auto logicalPlan = parseSelect(
        "SELECT sp_t.a "
        "FROM (sp_t JOIN sp_u ON a = b) "
        "JOIN sp_x ON a = d + 1");

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchScan("sp_t")
            .hashJoinInner(matchScan("sp_u"), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_x").project({"d + 1 AS k"}),
                {.keys = {{"a = k"}}})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(logicalPlan).plan,
        matchScan("sp_t")
            .shuffle({"a"})
            .hashJoinInner(
                matchScan("sp_u").shuffle({"b"}), {.keys = {{"a = b"}}})
            .hashJoinInner(
                matchScan("sp_x").project({"d + 1 AS k"}).shuffle({"k"}),
                {.keys = {{"a = k"}}})
            .gather()
            .build());
  }
}

TEST_P(JoinTest, fullJoinPartitioning) {
  // The key names sort opposite their creation order, so producer and consumer
  // canonicalization must still agree.
  addTableWithStats("t", {"z"}, 10'000);
  addTableWithStats("u", {"a"}, 100);

  const std::string query =
      "SELECT coalesce(z, a) AS k, count(*) "
      "FROM t FULL OUTER JOIN u ON z = a "
      "GROUP BY 1";

  {
    // The aggregation reuses the full join's coalesced-key partitioning.
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("t")
            .hashJoinFull(matchScan("u"), {.keys = {{"z = a"}}})
            .project({"coalesce(z, a) as k"})
            .localAggregation({"k"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"z"})
            .hashJoinFull(matchScan("u").shuffle({"a"}), {.keys = {{"z = a"}}})
            .project({"coalesce(z, a) as k"})
            .partialAggregation({"k"}, {"count(*) as count"})
            .localPartition({"k"})
            .finalAggregation({"k"}, {"count(count) as count"})
            .gather()
            .build());
  }

  {
    // Make t the build side so the physical join reverses the SQL operands.
    // The full join must still describe its output using canonical
    // coalesce(z, a), allowing the aggregation to reuse that partitioning
    // without a shuffle.
    testConnector_->setStats("t", 100, {{"z", {.numDistinct = 100}}});
    testConnector_->setStats("u", 10'000, {{"a", {.numDistinct = 10'000}}});

    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("u")
            .hashJoinFull(matchScan("t"), {.keys = {{"a = z"}}})
            .project({"coalesce(z, a) as k"})
            .localAggregation({"k"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        toDistributedPlan(query),
        matchScan("u")
            .shuffle({"a"})
            .hashJoinFull(matchScan("t").shuffle({"z"}), {.keys = {{"a = z"}}})
            .project({"coalesce(z, a) as k"})
            .partialAggregation({"k"}, {"count(*) as count"})
            .localPartition({"k"})
            .finalAggregation({"k"}, {"count(count) as count"})
            .gather()
            .build());
  }
}

// Inputs that both sit on one task keep that, and a full join is no
// exception even though it preserves neither side's key partitioning.
TEST_P(JoinTest, fullJoinGathered) {
  addTableWithStats("t", {"a"}, 10'000);
  addTableWithStats("u", {"b"}, 10'000);

  // An ungrouped aggregation leaves its result on one task, so both inputs
  // arrive gathered.
  const auto logicalPlan = parseSelect(
      "SELECT coalesce(x, y) AS k, count(*) "
      "FROM (SELECT count(a) AS x FROM t) "
      "FULL OUTER JOIN (SELECT count(b) AS y FROM u) ON x = y "
      "GROUP BY 1");

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .localAggregation({}, {"count(a) as x"})
          .hashJoinFull(
              matchScan("u").localAggregation({}, {"count(b) as y"}),
              {.keys = {{"x = y"}}})
          .project({"coalesce(x, y) as k"})
          .singleAggregation({"k"}, {"count(*) as count"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .distributedAggregation({}, {"count(a) as x"})
          .hashJoinFull(
              matchScan("u").distributedAggregation({}, {"count(b) as y"}),
              {.keys = {{"x = y"}}})
          .project({"coalesce(x, y) as k"})
          .singleAggregation({"k"}, {"count(*) as count"})
          .build());
}

// A full join over inputs each partitioned on the join key across drivers does
// not keep that partitioning, so an aggregation on the coalesced key
// repartitions across drivers.
TEST_P(JoinTest, fullJoinDriverPartitionedInputs) {
  addTableWithStats("t", {"a"}, 10'000);
  addTableWithStats("u", {"b"}, 10'000);

  const auto logicalPlan = parseSelect(
      "SELECT coalesce(x, y) AS k, count(*) "
      "FROM (SELECT a AS x FROM t GROUP BY a) "
      "FULL OUTER JOIN (SELECT b AS y FROM u GROUP BY b) ON x = y "
      "GROUP BY 1");

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .localAggregation({"a"}, {})
          .hashJoinFull(
              matchScan("u").localAggregation({"b"}, {}), {.keys = {{"a = b"}}})
          .project({"coalesce(a, b) as k"})
          .localAggregation({"k"}, {"count(*) as count"})
          .build());
}

// A join whose probe sits on one task receives its build on that task, with
// no exchange when the build is already there.
TEST_P(JoinTest, gatheredProbe) {
  addTableWithStats("t", {"a"}, 10'000);

  const auto logicalPlan = parseSelect(
      "SELECT 1 WHERE NOT EXISTS (SELECT a FROM t GROUP BY a LIMIT 1)");

  const auto matchProbe = [](core::PlanMatcherBuilder build) {
    return matchValues()
        .nestedLoopJoinLeftSemiProject(std::move(build))
        .aliases({"m"})
        .filter("NOT m")
        .projectNone()
        .project({"1"})
        .build();
  };

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchProbe(matchScan("t").singleAggregation({"a"}, {}).finalLimit(0, 1)));

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchProbe(matchScan("t")
                     .singleAggregation({"a"}, {})
                     .partialLimit(0, 1)
                     .localGather()
                     .singleAggregation({"a"}, {})
                     .finalLimit(0, 1)));

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchProbe(matchScan("t")
                     .singleAggregation({"a"}, {})
                     .partialLimit(0, 1)
                     .gather()
                     .localGather()
                     .singleAggregation({"a"}, {})
                     .finalLimit(0, 1)));
}

// A floating-point key is ineligible: -0.0 and 0.0 compare equal but hash
// differently, so the coalesce of a pair does not say where a row sits.
TEST_P(JoinTest, fullJoinFloatingPointKey) {
  testConnector_->addTable("t", ROW({"a"}, DOUBLE()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"b"}, DOUBLE()))
      ->setStats(10'000, {{"b", {.numDistinct = 10'000}}});
  optimizerOptions_.broadcastSizeLimit = 1;

  const auto logicalPlan = parseSelect(
      "SELECT coalesce(a, b) AS k, count(*) "
      "FROM t FULL OUTER JOIN u ON a = b "
      "GROUP BY 1");

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .hashJoinFull(matchScan("u"), {.keys = {{"a = b"}}})
          .project({"coalesce(a, b) as k"})
          .localAggregation({"k"}, {"count(*) as count"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchScan("t")
          .shuffle({"a"})
          .hashJoinFull(matchScan("u").shuffle({"b"}), {.keys = {{"a = b"}}})
          .project({"coalesce(a, b) as k"})
          .partialAggregation({"k"}, {"count(*) as count"})
          .shuffle({"k"})
          .localPartition({"k"})
          .finalAggregation({"k"}, {"count(count) as count"})
          .gather()
          .build());
}

TEST_P(JoinTest, crossThenLeft) {
  testConnector_->addTable("t", ROW({"t0", "t1"}, INTEGER()));
  testConnector_->addTable("u", ROW({"u0", "u1"}, BIGINT()));

  // Cross join t with u, then left join with an aggregation over values.
  auto query =
      "WITH v AS (SELECT v0, count(1) as v1 FROM (VALUES 1, 2, 3) as v(v0) GROUP BY 1) "
      "SELECT count(1) FROM (SELECT * FROM t, u) LEFT JOIN v ON t0 = v0 AND u0 = v1";
  SCOPED_TRACE(query);

  auto matcher =
      matchValues()
          .aggregation()
          .hashJoinRight(matchScan("u").nestedLoopJoin(matchScan("t")))
          .aggregation()
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

TEST_P(JoinTest, joinWithComputedAndProjectedKeys) {
  testConnector_->addTable("t", ROW({"t0", "t1"}, BIGINT()));
  testConnector_->addTable("u", ROW({"u0", "u1"}, BIGINT()));

  auto query =
      "WITH v AS (SELECT coalesce(t0, 0) as v0 FROM t) "
      "SELECT * FROM u LEFT JOIN v ON u0 = v0";
  SCOPED_TRACE(query);

  // V2 is better: it eliminates an identity Project above the join.
  auto matcher =
      matchScan("u")
          .hashJoin(matchScan("t").project({"coalesce(t0, 0) as v0"}))
          .projectIf(!useV2_, {"u0", "u1", "v0"})
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(JoinTest, crossThanOrderBy) {
  auto query = "SELECT length(n_name) FROM nation, region ORDER BY 1";
  SCOPED_TRACE(query);

  auto logicalPlan = parseSelect(query);
  auto plan = toSingleNodePlan(logicalPlan);
  AXIOM_ASSERT_PLAN(
      plan,
      matchScan("nation")
          .nestedLoopJoin(matchScan("region"))
          .project({"length(n_name) as l"})
          .orderBy({"l"})
          .project({"l"})
          .build());

  ASSERT_NO_THROW(planVelox(logicalPlan));
}

TEST_P(JoinTest, filterPushdownThroughCrossJoinUnnest) {
  {
    testConnector_->addTable(
        "t", ROW({"t0", "t1"}, {ROW({"a", "b"}, BIGINT()), ARRAY(BIGINT())}));

    auto query = "SELECT * FROM t, UNNEST(t1) WHERE t0.a > 0";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t").filter().unnest().build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    const parse::ParseOptions options = {.parseIntegerAsBigint = false};
    auto query =
        "SELECT * FROM (VALUES row(row(1, 2))) as t(x), UNNEST(array[1,2,3]) WHERE x.field0 > 0";
    SCOPED_TRACE(query);

    auto matcher =
        matchValues(
            makeNamedRowVector("data", makeArrayVector<int32_t>({{1, 2, 3}})))
            .unnest({}, {"data"})
            .aliases({"e"})
            .project({"row(1, 2) as x", "e"}, options)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(JoinTest, joinOnClause) {
  testConnector_->addTable("t", ROW({"t0"}, ROW({"a", "b"}, BIGINT())));
  testConnector_->addTable("u", ROW({"u0"}, ROW({"a", "b"}, BIGINT())));

  {
    auto query = "SELECT * FROM t JOIN u ON t0.a = u0.a";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t").project().hashJoin(matchScan("u").project()).build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query = "SELECT * FROM (SELECT t0, 1 FROM t) JOIN u ON t0.a = u0.a";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .project()
                       .hashJoin(matchScan("u").project())
                       .project({"t0", "1", "u0"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, leftJoinOverValues) {
  if (!useV2_) {
    return;
  }

  auto query =
      "SELECT * FROM (VALUES 1, 2, 3, 4) as t(x) LEFT JOIN (VALUES 1, 2) as u(y) ON x = y";
  SCOPED_TRACE(query);

  auto matcher =
      matchValues<int32_t>({"x"}, {{1}, {2}, {3}, {4}})
          .hashJoinLeft(
              matchValues<int32_t>({"y"}, {{1}, {2}})
                  .filter("y IN (1, 2, 3, 4)", {.parseIntegerAsBigint = false}),
              {.keys = {{"x = y"}}, .filter = ""})
          .project({"x", "y"})
          .build();

  auto logicalPlan = parseSelect(query);

  {
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    auto distributedPlan = planVelox(logicalPlan);
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(distributedPlan.plan, matcher);
  }
}

TEST_P(JoinTest, leftThenFilter) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("v", ROW({"p", "q"}, BIGINT()));

  // Post-LEFT JOIN filter that references only columns from the right-hand
  // (optional) table and doesn't eliminate NULLs.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE coalesce(z, 1) > 0";
    SCOPED_TRACE(query);

    // V2 is better: it eliminates an identity Project.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u").project({"x", "y + 1 as z"}),
                           core::JoinType::kLeft)
                       .filter()
                       .projectIf(!useV2_, {"a", "b", "c", "x", "z"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // A filter that does eliminate NULLs turns the LEFT JOIN into an INNER JOIN.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0";
    SCOPED_TRACE(query);

    // V2 materializes `z` before join fanout and restores `x` from the equal
    // key `a` after the join.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .filter("y + 1 > 0")
                               .projectIf(useV2_, {"x", "y + 1 as z"}),
                           core::JoinType::kInner)
                       .projectIf(useV2_, {"a", "b", "c", "a as x", "z"})
                       .projectIf(!useV2_, {"a", "b", "c", "x", "y + 1 as z"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // A filter with multiple conjuncts, some of which eliminate NULLs.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE coalesce(z, 1) > 0 AND z > 0";
    SCOPED_TRACE(query);

    // V2 materializes `z` before join fanout and restores `x` from the equal
    // key `a` after the join.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .filter("coalesce(y + 1, 1) > 0 AND y + 1 > 0")
                               .projectIf(useV2_, {"x", "y + 1 as z"}),
                           core::JoinType::kInner)
                       .projectIf(useV2_, {"a", "b", "c", "a as x", "z"})
                       .projectIf(!useV2_, {"a", "b", "c", "x", "y + 1 as z"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // The filter 'z > 0' references the optional side of the LEFT join. This
  // filter eliminates NULLs on the right side, so the LEFT join can be
  // converted to an INNER join. The filter is pushed down below the join.
  // Column 'z' is produced by the join and becomes unavailable after the join
  // is converted to INNER. Hence, references to 'z' in projections,
  // aggregations and order-by clauses must be replaced with the underlying
  // expression 'y + 1'.

  // Projection that references optional side column.
  {
    auto query =
        "SELECT z * 2 FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0";
    SCOPED_TRACE(query);

    // V2 is better: it materializes `z` once and reuses the alias instead of
    // expanding `y + 1` again after the join.
    auto matcher =
        matchScan("t")
            .hashJoinInner(
                matchScan("u").filter("y + 1 > 0").project({"x", "y + 1 as z"}))
            .project({"z * 2"})
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Aggregation that references optional side column.
  {
    auto query =
        "SELECT sum(z) FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0";
    SCOPED_TRACE(query);

    // V2 materializes `z` before join fanout and restores `x` from the equal
    // key `a` after sorting.
    auto matcher =
        matchScan("t")
            .hashJoinInner(
                matchScan("u").filter("y + 1 > 0").project({"x", "y + 1 as z"}))
            .aggregation()
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Order-by that references optional side column.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0 "
        "ORDER BY z DESC";
    SCOPED_TRACE(query);

    // V2 is better: it materializes `z` before join fanout so that it
    // eliminates the output-reconstruction Project after the join.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .filter("y + 1 > 0")
                               .projectIf(useV2_, {"x", "y + 1 as z"}),
                           core::JoinType::kInner)
                       .projectIf(!useV2_, {"y + 1 as z", "a", "b", "c", "x"})
                       .orderBy()
                       .projectIf(useV2_, {"a", "b", "c", "a as x", "z"})
                       .projectIf(!useV2_, {"a", "b", "c", "x", "z"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Multi-table filter that references both sides of the join. Since the filter
  // references the right side with default null behavior, it eliminates NULLs
  // on the right side, converting the LEFT join to an INNER join. The filter
  // cannot be pushed down below the join since it references both sides.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT * FROM u) ON a = x "
        "WHERE a > y";
    SCOPED_TRACE(query);

    // V2 is better: inside the join a equals x, so `a > y` becomes the
    // single-input `x > y` below the join, with no filter after it.
    auto matcher = useV2_
        ? matchScan("t")
              .hashJoin(
                  matchScan("u").filter("x > y"),
                  core::JoinType::kInner,
                  {.filter = ""})
              .project({"a", "b", "c", "a as x", "y"})
              .build()
        : matchScan("t")
              .hashJoin(matchScan("u"), core::JoinType::kInner)
              .filter("a > y")
              .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // cardinality(coalesce(...)) wrapping a column from the optional side.
  // cardinality is translated as a subfield access. The subfield getter must
  // propagate non-default null behavior from coalesce so that the LEFT join
  // is not incorrectly converted to INNER.
  {
    testConnector_->addTable(
        "card_t", ROW({"a", "b"}, {BIGINT(), ARRAY(BIGINT())}));
    testConnector_->addTable(
        "card_u", ROW({"x", "y"}, {BIGINT(), ARRAY(BIGINT())}));

    auto query =
        "SELECT * FROM card_t LEFT JOIN card_u ON a = x "
        "WHERE cardinality(coalesce(y, b)) > 0";
    SCOPED_TRACE(query);

    auto matcher = matchScan("card_t")
                       .hashJoin(matchScan("card_u"), core::JoinType::kLeft)
                       .filter("cardinality(coalesce(y, b)) > 0")
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Two LEFT JOINs where coalesce(left_col, outer_col) appears in both the
  // second JOIN condition and the WHERE clause. When the conjunct is pushed
  // between DerivedTables, replaceInputs must preserve non-default null
  // behavior flags.
  {
    auto query =
        "SELECT t.a, coalesce(t.b, u.y) "
        "FROM t "
        "LEFT JOIN u ON t.a = u.x AND t.b IS NULL "
        "LEFT JOIN v ON coalesce(t.b, u.y) = v.p "
        "WHERE coalesce(t.b, u.y) IS NOT NULL";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"), core::JoinType::kLeft)
                       .filter("not(is_null(coalesce(b, y)))")
                       .project()
                       .hashJoin(matchScan("v"), core::JoinType::kLeft)
                       .project()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, fullThenFilter) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  // Post-FULL JOIN filter made of conjuncts that each reference only one side
  // of the join and do not eliminate NULLs.
  {
    auto query =
        "SELECT * FROM t FULL JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE coalesce(z, 1) > 0 AND is_null(a)";
    SCOPED_TRACE(query);

    // V2 is better: it eliminates an identity Project.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u").project({"x", "y + 1 as z"}),
                           core::JoinType::kFull)
                       .filter("coalesce(z, 1) > 0 AND is_null(a)")
                       .projectIf(!useV2_)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Null-eliminating conjunct that references only right side turns FULL join
  // into LEFT or RIGHT join and gets pushed down below the join.
  {
    auto query =
        "SELECT * FROM t FULL JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0 AND is_null(a)";
    SCOPED_TRACE(query);

    // V2 is better: it materializes `z` before the join and eliminates the
    // output-reconstruction Project after the join.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .filter("y + 1 > 0")
                               .projectIf(useV2_, {"x", "y + 1 as z"}),
                           core::JoinType::kRight)
                       .filter("is_null(a)")
                       .projectIf(!useV2_)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query =
        "SELECT * FROM t FULL JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE coalesce(z, 1) > 0 AND a > 0";
    SCOPED_TRACE(query);

    // V2 is better: it eliminates an identity Project above the filter.
    auto matcher = matchScan("t")
                       .filter("a > 0")
                       .hashJoin(
                           matchScan("u")
                               .filterIf(useV2_, "x > 0")
                               .project({"x", "y + 1 as z"}),
                           core::JoinType::kLeft)
                       .filter("coalesce(z, 1) > 0")
                       .projectIf(!useV2_)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Two null-eliminating conjuncts, one on each side of the join turn the join
  // into an INNER join.
  {
    auto query =
        "SELECT * FROM t FULL JOIN (SELECT x, y + 1 as z FROM u) ON a = x "
        "WHERE z > 0 AND a > 0";
    SCOPED_TRACE(query);

    // V2 derives `x > 0` on u, materializes `z` before the join, and restores
    // `x` from the equal key `a` after the join.
    auto matcher =
        matchScan("t")
            .filter("a > 0")
            .hashJoin(
                matchScan("u")
                    .filter(useV2_ ? "y + 1 > 0 AND x > 0" : "y + 1 > 0")
                    .projectIf(useV2_, {"x", "y + 1 as z"}),
                core::JoinType::kInner)
            .projectIf(useV2_, {"a", "b", "c", "a as x", "z"})
            .projectIf(!useV2_)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // The filter references both left and right sides with default null behavior.
  // It eliminates both left-only rows (NULLs on right) and right-only rows
  // (NULLs on left), converting FULL join directly to INNER join.
  {
    auto query =
        "SELECT * FROM t FULL JOIN (SELECT * FROM u) ON a = x "
        "WHERE a > y";
    SCOPED_TRACE(query);

    // V2 is better: inside the join a equals x, so `a > y` becomes the
    // single-input `x > y` below the join, with no filter after it.
    auto matcher = useV2_
        ? matchScan("t")
              .hashJoin(
                  matchScan("u").filter("x > y"),
                  core::JoinType::kInner,
                  {.filter = ""})
              .project({"a", "b", "c", "a as x", "y"})
              .build()
        : matchScan("t")
              .hashJoin(matchScan("u"), core::JoinType::kInner)
              .filter("a > y")
              .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// Verifies that ON clause conjuncts referencing only the right (null-supplying)
// side of a LEFT JOIN are pushed down as filters on the right input.
TEST_P(JoinTest, leftJoinOnClausePushdown) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  // Right-side-only ON conjunct is pushed down as a filter on the right input.
  {
    auto query = "SELECT * FROM t LEFT JOIN u ON a = x AND y > 0";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .hashJoin(matchScan("u").filter("y > 0"), core::JoinType::kLeft)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Left-side-only ON conjunct is NOT pushed down. It stays in the join
  // condition.
  {
    auto query = "SELECT * FROM t LEFT JOIN u ON a = x AND b > 0";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t").hashJoin(matchScan("u"), core::JoinType::kLeft).build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Both-sides ON conjunct is NOT pushed down.
  {
    auto query = "SELECT * FROM t LEFT JOIN u ON a = x AND b > y";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t").hashJoin(matchScan("u"), core::JoinType::kLeft).build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Right-side-only ON conjunct pushed through a subquery DT.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y + 1 as z FROM u) "
        "ON a = x AND z > 0";
    SCOPED_TRACE(query);

    // V2 is better: it materializes `z` before join fanout so that it
    // eliminates the output-reconstruction Project after the join.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .filter("y + 1 > 0")
                               .projectIf(useV2_, {"x", "y + 1 as z"})
                               .projectIf(!useV2_, {"x", "y + 1"}),
                           core::JoinType::kLeft)
                       .projectIf(!useV2_)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Right-side-only ON conjunct pushed into HAVING of a DT with aggregation.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, sum(y) as s FROM u GROUP BY x) "
        " ON a = x AND s > 10";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u")
                               .singleAggregation({"x"}, {"sum(y) as s"})
                               .filter("s > 10"),
                           core::JoinType::kLeft)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Right-side-only ON conjunct on a grouping key pushed below aggregation.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, sum(y) as s FROM u GROUP BY x) "
        "ON a = x AND x > 0";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u").filter("x > 0").singleAggregation(
                               {"x"}, {"sum(y)"}),
                           core::JoinType::kLeft)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Right-side-only ON conjunct is not pushed through LIMIT. V2 pushes it
  // below the join but keeps it above LIMIT.
  // TODO: Support pushing conjuncts below LIMIT.
  {
    auto query =
        "SELECT * FROM t LEFT JOIN (SELECT x, y FROM u LIMIT 10) "
        " ON a = x AND y > 0";
    SCOPED_TRACE(query);

    // V2 is better: it moves the right-only predicate below the join while
    // keeping it above Limit, which preserves the query semantics.
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u").limit().filterIf(useV2_, "y > 0"),
                           core::JoinType::kLeft)
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, constantFalseOuterJoinElimination) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  // Constant false ON conjunct (1 > 2) means no right rows can ever match.
  // The join is eliminated entirely; left rows survive with NULL right columns.
  {
    auto query = "SELECT * FROM t LEFT JOIN u ON a = x AND 1 > 2";
    SCOPED_TRACE(query);

    // The optimal plan scans only 't' and projects NULLs for 'u' columns.
    auto matcher =
        matchScan("t").project({"a", "b", "c", "null", "null"}).build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Constant false ON conjunct (1 > 2) means no left rows can ever match.
  // The join is eliminated entirely; right rows survive with NULL left columns.
  {
    auto query = "SELECT * FROM t RIGHT JOIN u ON a = x AND 1 > 2";
    SCOPED_TRACE(query);

    // The optimal plan scans only 'u' and projects NULLs for 't' columns.
    auto matcher =
        matchScan("u").project({"null", "null", "null", "x", "y"}).build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, impliedJoins) {
  addTableWithStats("t", {"a", "b"}, 10'000);
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(
          1'000, {{"x", {.numDistinct = 10}}, {"y", {.numDistinct = 1'000}}});
  testConnector_->addTable("v", ROW({"n", "m"}, BIGINT()))
      ->setStats(100, {{"n", {.numDistinct = 100}}});

  // Transitive: t.a = u.x AND u.x = v.n implies t.a = v.n. With v being the
  // smallest table, the optimizer should join t with v first using the
  // implied join key.
  {
    auto query = "SELECT count(*) FROM t, u, v WHERE t.a = u.x AND u.x = v.n";
    SCOPED_TRACE(query);

    // V2 is better: both plans join t with v first, but V2 places the smaller
    // t-v result on the build side of the root join.
    auto matcher = useV2_
        ? matchScan("u")
              .hashJoin(
                  matchScan("t").hashJoin(
                      matchScan("v"), core::JoinType::kInner),
                  core::JoinType::kInner)
              .aggregation()
              .build()
        : matchScan("t")
              .hashJoin(matchScan("v"), core::JoinType::kInner)
              .hashJoin(matchScan("u"), core::JoinType::kInner)
              .aggregation()
              .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Same-table columns in one equivalence class: t.a = u.x AND t.a = t.b puts
  // t.a and t.b (both from t) in the same class. addImpliedJoins must skip
  // same-table pairs. t.a = t.b becomes a filter on t, and the redundant
  // implied key (t.b, u.x) is removed.
  {
    auto query = "SELECT count(*) FROM t JOIN u ON t.a = u.x AND t.a = t.b";
    SCOPED_TRACE(query);

    // V2 is better: it drops `b` after evaluating the filter, narrowing the
    // join input to the key column `a`.
    auto matcher =
        matchScan("u")
            .hashJoin(
                matchScan("t").filter("a = b").projectIf(useV2_, {"a"}),
                core::JoinType::kInner)
            .aggregation()
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Separate equivalence classes: no same-table filter.
  {
    auto query = "SELECT count(*) FROM t JOIN u ON t.a = u.x AND t.b = u.y";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"), core::JoinType::kInner)
                       .aggregation()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // LEFT JOIN: no same-table filter on preserved side; both keys preserved.
  {
    auto query =
        "SELECT count(*) FROM t LEFT JOIN u ON t.a = u.x AND t.b = u.x";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"), core::JoinType::kLeft)
                       .aggregation()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Inner join is on t.b = u.y (not equivalent to u.x). No implied edge is
  // added for the semi-join key u.x.
  {
    auto query =
        "SELECT * FROM t, u "
        "WHERE t.b = u.y AND u.x IN (SELECT n FROM v)";
    SCOPED_TRACE(query);

    // V2 is better in applying the semi-join before the inner join, but worse
    // in adding an output-key reconstruction Project.
    // TODO: Eliminate the V2 output-key reconstruction Project.
    auto matcher = useV2_
        ? matchScan("t")
              .hashJoin(
                  matchScan("u").hashJoin(
                      matchScan("v"), core::JoinType::kLeftSemiFilter),
                  core::JoinType::kInner)
              .project()
              .build()
        : matchScan("t")
              .hashJoin(matchScan("u"), core::JoinType::kInner)
              .hashJoin(matchScan("v"), core::JoinType::kLeftSemiFilter)
              .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, impliedSameInputJoinFilters) {
  if (!useV2_) {
    return;
  }

  addTableWithStats("t", {"a", "b"}, 10'000);
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(
          1'000, {{"x", {.numDistinct = 10}}, {"y", {.numDistinct = 1'000}}});
  testConnector_->addTable("v", ROW({"n", "m"}, BIGINT()))
      ->setStats(100, {{"n", {.numDistinct = 100}}});

  // An explicit same-table equality is applied once before the join.
  {
    auto query =
        "SELECT count(*) FROM t JOIN u ON t.a = u.x AND t.b = u.x WHERE t.a = t.b";
    SCOPED_TRACE(query);

    auto matcher = matchScan("u")
                       .hashJoinInner(
                           matchScan("t").filter("a = b").project({"a"}),
                           {.keys = {{"x = a"}}, .filter = ""})
                       .singleAggregation({}, {"count(*)"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Two join equalities imply an equality between columns of the same table.
  {
    auto query = "SELECT count(*) FROM t JOIN u ON t.a = u.x AND t.b = u.x";
    SCOPED_TRACE(query);

    auto matcher = matchScan("u")
                       .hashJoinInner(
                           matchScan("t").filter("a = b").project({"a"}),
                           {.keys = {{"x = a"}}, .filter = ""})
                       .singleAggregation({}, {"count(*)"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // The same-table equality is applied before joining a third table.
  {
    auto query =
        "SELECT count(*) FROM t "
        "JOIN u ON t.a = u.x AND t.b = u.x "
        "JOIN v ON u.x = v.n";
    SCOPED_TRACE(query);

    auto matcher = matchScan("u")
                       .hashJoinInner(
                           matchScan("v").hashJoinInner(
                               matchScan("t").filter("a = b").project({"a"}),
                               {.keys = {{"n = a"}}, .filter = ""}),
                           {.keys = {{"x = a"}}, .filter = ""})
                       .singleAggregation({}, {"count(*)"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(JoinTest, impliedSemiJoinPropagation) {
  addTableWithStats("t", {"a", "b"}, 10'000);
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(
          1'000, {{"x", {.numDistinct = 10}}, {"y", {.numDistinct = 1'000}}});
  testConnector_->addTable("v", ROW({"n", "m"}, BIGINT()))
      ->setStats(100, {{"n", {.numDistinct = 100}}});

  // t.a = u.x lets the semi-join on u.x → v.n apply to t.a. That semi-join
  // has fanout 100/10000 = 0.01, so it is placed before the inner join with
  // u.
  auto query =
      "SELECT * FROM t, u "
      "WHERE t.a = u.x AND u.x IN (SELECT n FROM v)";
  SCOPED_TRACE(query);

  auto matcher =
      matchScan("u")
          .hashJoinInner(
              matchScan("t").hashJoinLeftSemiFilter(
                  matchScan("v"), {.keys = {{"a = n"}}, .filter = ""}),
              {.keys = {{"x = a"}}, .filter = ""})
          .project({"a", "b", "a", "y"})
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Implied join edges from an equivalence class must not reference tables
// outside a subset DT's tableSet.
TEST_P(JoinTest, impliedJoinChain) {
  testConnector_->addTable("t1", ROW({"id1", "data1"}, BIGINT()))
      ->setStats(1'000'000, {{"id1", {.numDistinct = 1'000'000}}});
  testConnector_->addTable("t2", ROW({"id2", "data2"}, BIGINT()))
      ->setStats(100, {{"id2", {.numDistinct = 100}}});
  testConnector_->addTable("t3", ROW({"id3", "data3"}, BIGINT()))
      ->setStats(100, {{"id3", {.numDistinct = 100}}});
  testConnector_->addTable("t4", ROW({"id4", "data4"}, BIGINT()))
      ->setStats(100, {{"id4", {.numDistinct = 100}}});

  auto ctx = makeContext();
  auto logicalPlan =
      lp::PlanBuilder{ctx}
          .tableScan("t1")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("t2"), "id1 = id2")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("t3"), "id2 = id3")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("t4"), "id3 = id4")
          .build();

  auto plan = toSingleNodePlan(logicalPlan);

  // V2 is better in keeping the small dimensions as successive build inputs,
  // but worse in adding an output-key reconstruction Project.
  // TODO: Eliminate the V2 output-key reconstruction Project.
  auto matcher = useV2_ ? matchScan("t1")
                              .hashJoin(matchScan("t2"))
                              .hashJoin(matchScan("t3"))
                              .hashJoin(matchScan("t4"))
                              .project()
                              .build()
                        : matchScan("t3")
                              .hashJoin(matchScan("t1")
                                            .hashJoin(matchScan("t2"))
                                            .hashJoin(matchScan("t4")))
                              .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A condition that reads both join inputs moves to one input when the join
// keys rewrite it into that input's columns. Inside an inner join the keys are
// equal, so the join keeps no copy of it.
TEST_P(JoinTest, conditionThroughJoinKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("v", ROW({"k", "m"}, BIGINT()));
  {
    auto plan = toSingleNodePlan(
        "SELECT t.b FROM t JOIN u ON t.a = u.x WHERE t.a < u.y");
    auto matcher = matchScan("t")
                       .hashJoinInner(
                           matchScan("u").filter("x < y").project({"x"}),
                           {.keys = {{"a = x"}}, .filter = ""})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
  {
    auto plan = toSingleNodePlan(
        "SELECT t.b FROM t JOIN u ON t.a = u.x JOIN v ON u.y = v.k "
        "WHERE t.a < v.k");
    auto matcher =
        matchScan("t")
            .hashJoinInner(
                matchScan("u").filter("x < y"),
                {.keys = {{"a = x"}}, .filter = ""})
            .hashJoinInner(matchScan("v"), {.keys = {{"y = k"}}, .filter = ""})
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
  {
    // The WHERE reduces the FULL join to inner. Its conjuncts then read the
    // left key for the right one, with the keys non-null, as above a written
    // inner join: coalesce(t.a, 0) reads as t.a, and a < 3 factors out.
    auto plan = toSingleNodePlan(
        "SELECT t.b FROM t FULL JOIN u ON t.a = u.x "
        "WHERE ((coalesce(t.a, 0) < 3 AND t.b > u.y) "
        "OR (u.x < 3 AND u.y < 0)) AND t.b >= 0 AND u.y > 0");
    auto matcher = matchScan("t")
                       .filter("a < 3 AND b >= 0")
                       .hashJoinInner(
                           matchScan("u").filter("x < 3 AND y > 0"),
                           {.keys = {{"a = x"}}, .filter = "b > y OR y < 0"})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// TODO: Assert the V2 plans after transitive inference handles pending
// equalities before they become join keys.
TEST_P(JoinTest, impliedFilters) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 100}}});
  testConnector_->addTable("v", ROW({"k", "m"}, BIGINT()))
      ->setStats(100, {{"k", {.numDistinct = 100}}});

  // Equality propagates from t.a to u.x via the join equivalence.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a = 5";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("u")
            .filter("x = 5")
            .hashJoin(matchScan("t").filter("a = 5"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // Range propagates similarly.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a > 100";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .filter("a > 100")
            .hashJoin(matchScan("u").filter("x > 100"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // IN propagates across the equivalence.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a IN (1, 2, 3)";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("u")
            .filter("x IN (1, 2, 3)")
            .hashJoin(
                matchScan("t").filter("a IN (1, 2, 3)"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // IS NULL propagates across the equivalence. Sound under inner-join
  // semantics: t.a = u.x already rejects NULL on both sides, so adding
  // u.x IS NULL on u (and the original t.a IS NULL on t) does not change the
  // result, but lets the storage layer prune NULL rows before the join.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a IS NULL";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("u")
            .filter("x IS NULL")
            .hashJoin(
                matchScan("t").filter("a IS NULL"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // IS NOT NULL likewise propagates.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a IS NOT NULL";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .filter("a IS NOT NULL")
            .hashJoin(
                matchScan("u").filter("x IS NOT NULL"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // Three-table chain: t.a = u.x AND u.x = v.k puts t.a, u.x, v.k in one
  // equivalence class. A filter on t.a propagates to both u.x and v.k.
  {
    auto query =
        "SELECT * FROM t, u, v "
        "WHERE t.a = u.x AND u.x = v.k AND t.a = 5";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("u")
            .filter("x = 5")
            .hashJoin(matchScan("t").filter("a = 5"), core::JoinType::kInner)
            .hashJoin(matchScan("v").filter("k = 5"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

// Pushing `random()` below a join that can duplicate rows changes how often it
// is evaluated and can change query results.
TEST_P(JoinTest, impliedFilterNonPropagation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 100}}});

  // Non-deterministic predicates do not propagate.
  {
    auto query =
        "SELECT * FROM t, u "
        "WHERE t.a = u.x AND t.a = cast(random() * 100 as bigint)";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoinInner(matchScan("u"))
                       .filter("a = cast(rand() * 100.0 as bigint)")
                       .projectIf(useV2_, {"a", "b", "a as x", "y"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // The predicate is not propagated even when neither join key is in the
  // output.
  {
    auto query =
        "SELECT count(*) FROM t JOIN u ON t.a = u.x "
        "WHERE t.a > 10000 * random()";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(matchScan("u"), core::JoinType::kInner)
                       .filter("a::double > 10000.0 * rand()")
                       .singleAggregation({}, {"count(*)"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
  }

  // A predicate written in the ON clause is not pushed into an input either.
  {
    auto query = "SELECT count(*) FROM t JOIN u ON t.a = u.x AND t.a > rand()";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .hashJoinInner(matchScan("u"), {.filter = "a::double > rand()"})
            .singleAggregation({}, {"count(*)"})
            .build();

    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
  }

  // A non-deterministic equality is a join condition, not a join key: a key
  // would be evaluated once per row of its input rather than once per pair.
  {
    auto query = "SELECT count(*) FROM t JOIN u ON t.a + rand() = u.x";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .project({"a::double as ta"})
            .nestedLoopJoinInner(
                matchScan("u").project({"x::double as ux"}), "ta + rand() = ux")
            .singleAggregation({}, {"count(*)"})
            .build();

    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matcher);
  }
}

TEST_P(JoinTest, impliedFilterDedup) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 100}}});

  // Predicates already present on both sides should not be duplicated by
  // inference.
  {
    auto query = "SELECT * FROM t, u WHERE t.a = u.x AND t.a = 5 AND u.x = 5";
    SCOPED_TRACE(query);

    // V2 is worse: it adds a Project to reconstruct both equivalent join-key
    // names in the output.
    // TODO: Eliminate the V2 output-key reconstruction Project.
    auto matcher =
        matchScan("u")
            .filter("x = 5")
            .hashJoin(matchScan("t").filter("a = 5"), core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

// Three or more columns from the same table in one equivalence class.
TEST_P(JoinTest, impliedSameTableEquality) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x"}, BIGINT()));

  // Three same-table columns produce a = b and a = c filters.
  {
    auto query =
        "SELECT count(*) FROM t "
        "JOIN u ON t.a = u.x AND t.b = u.x AND t.c = u.x";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .filter("a = b AND a = c")
                       // Only the column the join still keys on reaches it.
                       .projectIf(useV2_, {"a"})
                       .hashJoinInner(matchScan("u"), {.keys = {{"a = x"}}})
                       .aggregation()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// Equivalence class with same-table columns on both sides of the join.
TEST_P(JoinTest, impliedSameTableEqualityBothSides) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  // t.a = u.x AND t.b = u.x AND t.a = u.y creates equivalence class
  // {t.a, t.b, u.x, u.y}. Pushes a = b on t and x = y on u.
  {
    auto query =
        "SELECT count(*) FROM t "
        "JOIN u ON t.a = u.x AND t.b = u.x AND t.a = u.y";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .filter("a = b")
            .projectIf(useV2_, {"a"})
            .hashJoinInner(
                matchScan("u").filter("x = y").projectIf(useV2_, {"x"}),
                {.keys = {{"a = x"}}})
            .aggregation()
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// With GROUP BY a, b, the synthesized a = b references only grouping keys
// and is pushed below the aggregation onto t's scan.
TEST_P(JoinTest, impliedSameTableEqualityBelowAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x"}, BIGINT()));

  auto query =
      "SELECT count(*) FROM (SELECT a, b FROM t GROUP BY a, b) AS gb "
      "JOIN u ON gb.a = u.x AND gb.b = u.x";
  SCOPED_TRACE(query);

  auto matcher = matchScan("t")
                     .filter("a = b")
                     .singleAggregation({"a", "b"}, {})
                     // v1 narrows the aggregation to the surviving key with a
                     // projection; v2 reads only that key without one.
                     .projectIf(!useV2_, {"a"})
                     .hashJoin(matchScan("u"), core::JoinType::kInner)
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Synthesis into HAVING: when an equivalence class member is an aggregate
// output, the implied equality can't push below the aggregation and stays
// as a post-aggregation Filter (HAVING).
TEST_P(JoinTest, impliedSameTableEqualityInHaving) {
  addTableWithStats("t", {"k"}, 10'000);
  testConnector_->addTable("u", ROW({"x"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  auto query =
      "SELECT count(*) FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) AS agg "
      "JOIN u ON agg.k = u.x AND agg.c = u.x";
  SCOPED_TRACE(query);

  auto matcher = matchScan("u")
                     .hashJoin(
                         matchScan("t")
                             .singleAggregation({"k"}, {"count(*) as c"})
                             .filter("k = c")
                             // v1 narrows the aggregation to the surviving key
                             // with a projection; v2 reads only that key
                             // without one.
                             .projectIf(!useV2_, {"k"}),
                         core::JoinType::kInner)
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// With a LIMIT in the way, the synthesized equality lands as a Filter
// above the Limit. The redundant join key is still dropped.
TEST_P(JoinTest, impliedSameTableEqualityBlockedByLimit) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x"}, BIGINT()));

  auto query =
      "SELECT count(*) FROM (SELECT a, b FROM t LIMIT 100) AS lim "
      "JOIN u ON lim.a = u.x AND lim.b = u.x";
  SCOPED_TRACE(query);

  auto matcher = matchScan("t")
                     .limit()
                     .filter("a = b")
                     .hashJoinInner(matchScan("u"), {.keys = {{"a = x"}}})
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Explicit WHERE and synthesized equality converge on the same LIMIT DT
// target. The filter appears exactly once above the Limit.
TEST_P(JoinTest, impliedSameTableEqualityBlockedByLimitDedup) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x"}, BIGINT()));

  auto query =
      "SELECT count(*) FROM (SELECT a, b FROM t LIMIT 100) AS lim "
      "JOIN u ON lim.a = u.x AND lim.b = u.x "
      "WHERE lim.a = lim.b";
  SCOPED_TRACE(query);

  auto matcher = matchScan("t")
                     .limit()
                     .filter("a = b")
                     .hashJoinInner(matchScan("u"), {.keys = {{"a = x"}}})
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// The null-supplying (right) side of a LEFT join gets same-table equality
// filters when multiple ON-clause conditions pair different right-side
// columns with the same left-side column. For t LEFT JOIN u ON u.x = t.a
// AND u.y = t.a, any u row in the output must satisfy both conditions, so
// u.x = u.y holds.
TEST_P(JoinTest, impliedSameTableEqualityOuterJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  // u.x = t.a AND u.y = t.a implies u.x = u.y, which can be pushed
  // to u's scan since unmatched u rows never appear in the result.
  {
    auto query =
        "SELECT count(*) FROM t LEFT JOIN u ON u.x = t.a AND u.y = t.a";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .hashJoin(
                matchScan("u").filter("x = y").projectIf(useV2_, {"x"}),
                core::JoinType::kLeft)
            .aggregation()
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // t.a = u.x AND t.b = u.x implies t.a = t.b. Unmatched t rows appear in the
  // result, so v2 checks it in the join condition.
  {
    auto query =
        "SELECT count(*) FROM t LEFT JOIN u ON t.a = u.x AND t.b = u.x";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u"),
                           core::JoinType::kLeft,
                           {.keys = {{"a = x"}}, .filter = "a = b"})
                       .aggregation()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// SEMI join (EXISTS) gets slot-pattern same-table eq synthesis on its
// subquery side: surviving left rows require a matching right row, so the
// same-table eq on the right side is sound.
TEST_P(JoinTest, impliedSameTableEqualitySemiJoin) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  auto query =
      "SELECT count(*) FROM t WHERE EXISTS ("
      "  SELECT 1 FROM u WHERE u.x = t.a AND u.y = t.a)";
  SCOPED_TRACE(query);

  auto matcher =
      matchScan("t")
          .hashJoin(
              matchScan("u").filter("x = y").projectIf(useV2_, {"x"}),
              core::JoinType::kLeftSemiFilter)
          .aggregation()
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// RIGHT JOIN is normalized to LEFT JOIN; same-table synthesis fires on
// the (now-right) u side, producing u.x = u.y.
TEST_P(JoinTest, impliedSameTableEqualityRightJoinNormalized) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(
          1'000, {{"x", {.numDistinct = 10}}, {"y", {.numDistinct = 1'000}}});

  auto query = "SELECT count(*) FROM u RIGHT JOIN t ON u.x = t.a AND u.y = t.a";
  SCOPED_TRACE(query);

  auto matcher =
      matchScan("t")
          // v2 also drops the key the filter makes redundant, so it reads only
          // the surviving one.
          .hashJoinLeft(
              matchScan("u").filter("x = y").projectIf(useV2_, {"x"}),
              {.keys = useV2_ ? std::vector<std::string>{"a = x"}
                              : std::vector<std::string>{"a = x", "a = y"}})
          .aggregation()
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// FULL OUTER slot synthesis is unsound on either side (unmatched rows on
// both sides survive with NULLs; a filter would drop them). u must NOT
// get u.x = u.y.
TEST_P(JoinTest, impliedSameTableEqualityFullOuterJoinSkipped) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  auto query =
      "SELECT count(*) FROM t FULL OUTER JOIN u ON u.x = t.a AND u.y = t.a";
  SCOPED_TRACE(query);

  // u must have no filter — slot synthesis is unsound for FULL OUTER. v2
  // checks x = y in the join condition instead.
  auto matcher = matchScan("t")
                     .hashJoin(
                         matchScan("u"),
                         core::JoinType::kFull,
                         {.keys = {{"a = x"}}, .filter = "x = y"})
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Same-table equalities must NOT be inferred for the null-supplying side
// when the right-side keys are paired with *different* left-side keys. For
// t LEFT JOIN u ON t.a = u.x AND t.b = u.y, u.x = u.y does not follow
// because t.a and t.b can differ.
TEST_P(JoinTest, impliedSameTableEqualityMismatchedLeftKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  auto query = "SELECT count(*) FROM t LEFT JOIN u ON t.a = u.x AND t.b = u.y";
  SCOPED_TRACE(query);

  // u must have no filter — u.x = u.y must not be inferred.
  auto matcher = matchScan("t")
                     .hashJoin(matchScan("u"), core::JoinType::kLeft)
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Same-table equalities must NOT be pushed to the preserved (left) side of a
// left join. t rows can appear in the output without matching any u row, so
// t.a = t.b cannot be inferred from ON t.a = u.x AND t.b = u.x.
TEST_P(JoinTest, impliedSameTableEqualityPreservedSide) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 10}}});

  auto query = "SELECT count(*) FROM t LEFT JOIN u ON t.a = u.x AND t.b = u.x";
  SCOPED_TRACE(query);

  // t must have no filter — t.a = t.b must not be inferred.
  auto matcher = matchScan("t")
                     .hashJoin(matchScan("u"), core::JoinType::kLeft)
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A LEFT join whose condition has no equality, over a join of three tables,
// plans as a nested loop join.
TEST_P(JoinTest, leftJoinNoEqualitiesMultipleTables) {
  auto query =
      "WITH base AS ("
      "   SELECT n_nationkey, n_name "
      "   FROM nation, region "
      "   WHERE n_regionkey = r_regionkey"
      "), "
      "with_exists AS ("
      "   SELECT *, "
      "       EXISTS ("
      "           SELECT 1 FROM customer WHERE c_nationkey = n_nationkey"
      "       ) AS has_customer "
      "   FROM base"
      ") "
      "SELECT * FROM with_exists LEFT JOIN supplier ON s_nationkey > n_nationkey";
  SCOPED_TRACE(query);

  // The rename of the EXISTS result runs above the LEFT join.
  auto matcher = matchScan("nation")
                     .hashJoin(matchScan("region"), core::JoinType::kInner)
                     .hashJoin(
                         matchScan("customer"),
                         core::JoinType::kLeftSemiProject,
                         {.nullAware = false})
                     .aliases({std::nullopt, std::nullopt, "m"})
                     .nestedLoopJoinLeft(
                         matchScan("supplier"), "n_nationkey < s_nationkey")
                     .project(
                         {"n_nationkey",
                          "n_name",
                          "m",
                          "s_suppkey",
                          "s_name",
                          "s_address",
                          "s_nationkey",
                          "s_phone",
                          "s_acctbal",
                          "s_comment"})
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// LEFT-to-INNER JOIN conversion with aggregation. replaceJoinOutputs must not
// replace post-aggregation references (exprs) with pre-aggregation expressions.
TEST_P(JoinTest, leftToInnerWithAggregation) {
  testConnector_->addTable("t", ROW("a", INTEGER()));
  testConnector_->addTable("u", ROW({"x", "y"}, {INTEGER(), DOUBLE()}));

  // The WHERE filter on b.x triggers LEFT-to-INNER conversion. The DISTINCT
  // creates an aggregation whose grouping key is the join output column for
  // CAST(y AS REAL). replaceJoinOutputs must not replace the post-aggregation
  // reference in exprs with the raw pre-aggregation expression.
  auto query =
      "SELECT DISTINCT b.c "
      "FROM t "
      "LEFT JOIN ("
      "    SELECT x, CAST(y AS REAL) AS c FROM u"
      "    CROSS JOIN UNNEST(ARRAY[1]) AS v(n)"
      ") AS b ON t.a = b.x "
      "WHERE b.x > 0";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(query);

  // V2 is better: it derives `a > 0` on t, materializes the cast once before
  // DISTINCT, and eliminates the V1 output-reconstruction Projects.
  auto matcher =
      matchScan("t")
          .filter("a > 0")
          .hashJoinInner(
              matchScan("u").filter("x > 0").project().unnest().project(
                  {"x", "cast(y as REAL) as c"}))
          .distinct()
          .build();

  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Two aliases of the same source column (b AS x, b AS y) from a LEFT JOIN.
// addJoinColumns must deduplicate and produce only one join output column.
TEST_P(JoinTest, duplicateJoinOutputColumns) {
  testConnector_->addTable("t", ROW("k", INTEGER()));
  testConnector_->addTable("u", ROW({"k", "a", "b"}, INTEGER()));

  // Bare SELECT: the join outputs a single column for b, a Project above
  // produces both x and y from it.
  {
    auto query =
        "SELECT x, y "
        "FROM t "
        "LEFT JOIN ("
        "    SELECT k, b AS x, b AS y FROM u"
        ") AS s ON t.k = s.k";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);

    auto matcher = matchScan("u")
                       .hashJoinRight(matchScan("t"))
                       .project({"b as x", "b as y"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // DISTINCT: the aggregation must not have duplicate grouping keys.
  {
    auto query =
        "SELECT DISTINCT s.x, s.y "
        "FROM t "
        "LEFT JOIN ("
        "    SELECT k, b AS x, b AS y FROM u"
        ") AS s ON t.k = s.k";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);

    auto matcher = matchScan("u")
                       .hashJoinRight(matchScan("t"))
                       .distinct()
                       .project({"b as x", "b as y"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // DISTINCT + WHERE that converts LEFT to INNER.
  {
    auto query =
        "SELECT DISTINCT s.x, s.y "
        "FROM t "
        "LEFT JOIN ("
        "    SELECT k, a, b AS x, b AS y FROM u"
        ") AS s ON t.k = s.k "
        "WHERE s.a = 1";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);

    // V2 drops the filter-only `a` column before the join.
    auto matcher = matchScan("t")
                       .hashJoinInner(matchScan("u")
                                          .aliases({"k", "b", "a"})
                                          .filter("a = 1")
                                          .project({"k", "b"}))
                       .distinct()
                       .project({"b as x", "b as y"})
                       .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(JoinTest, dphypBudgetFallsBackToGreedy) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t1", ROW({"id1", "data1"}, BIGINT()))
      ->setStats(100, {{"id1", {.numDistinct = 100}}});
  testConnector_->addTable("t2", ROW({"id2", "data2"}, BIGINT()))
      ->setStats(200, {{"id2", {.numDistinct = 200}}});
  testConnector_->addTable("t3", ROW({"id3", "data3"}, BIGINT()))
      ->setStats(400, {{"id3", {.numDistinct = 400}}});

  auto ctx = makeContext();
  auto logicalPlan =
      lp::PlanBuilder{ctx}
          .tableScan("t1")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("t2"), "id1 = id2")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("t3"), "id2 = id3")
          .build();

  {
    SCOPED_TRACE("Greedy Operator Ordering fallback");
    optimizerOptions_.dphypEnumerationBudget = 1;
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t3")
                       .hashJoin(matchScan("t2").hashJoin(matchScan("t1")))
                       .project()
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    SCOPED_TRACE("exhaustive DPhyp");
    optimizerOptions_.dphypEnumerationBudget = 0;
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t2")
                       .hashJoin(matchScan("t3").hashJoin(matchScan("t1")))
                       .project()
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(JoinTest, dphypGreedySnowflake) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("fact", ROW({"fact_a", "fact_b"}, BIGINT()))
      ->setStats(
          10'000'000,
          {{"fact_a", {.numDistinct = 100}}, {"fact_b", {.numDistinct = 100}}});
  addTableWithStats("dim_a", {"da_key", "da_sub"}, 100);
  addTableWithStats("sub_a", {"sa_key"}, 10);
  addTableWithStats("dim_b", {"db_key", "db_sub"}, 100);
  addTableWithStats("sub_b", {"sb_key"}, 10);

  auto ctx = makeContext();
  auto logicalPlan =
      lp::PlanBuilder{ctx}
          .tableScan("fact")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("dim_a"), "fact_a = da_key")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("sub_a"), "da_sub = sa_key")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("dim_b"), "fact_b = db_key")
          .innerJoin(lp::PlanBuilder{ctx}.tableScan("sub_b"), "db_sub = sb_key")
          .build();

  optimizerOptions_.dphypEnumerationBudget = 1;
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("fact")
                     .hashJoin(matchScan("dim_a").hashJoin(matchScan("sub_a")))
                     .hashJoin(matchScan("dim_b").hashJoin(matchScan("sub_b")))
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An inner join against constant rows restricts the other side to the values
// those rows hold, so each join key gets a filter on the other input. A
// one-row input restricts to a single value, leaving the join nothing to do.
TEST_P(JoinTest, constantInput) {
  testConnector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  // Several rows restrict the key to their values; the join stays to reject
  // what the filter admits but no row matches.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES 1, 3) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .filter("a in (1, 3)")
            .hashJoinInner(matchValues())
            .build());
  }

  // Each key is restricted on its own.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES (1, 5), (3, 5)) AS v(k, m) "
        "ON t.a = v.k AND t.b = v.m");
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .filter("a in (1, 3) AND b = 5")
            .hashJoinInner(matchValues())
            .build());
  }

  // Nothing equals null, so a key that holds only nulls empties the join.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES CAST(NULL AS INTEGER), "
        "CAST(NULL AS INTEGER)) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(plan, matchValues().build());
  }

  // Nulls among the rows restrict the other side to the non-null values.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES 1, 3, NULL) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .filter("a in (1, 3)")
            .hashJoinInner(matchValues())
            .build());
  }

  // One row leaves an equality and no join.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES 1) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").filter("a = 1").project({"1"}).build());
  }

  // The equality reaches the pass above the join rather than as a join key.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t, (VALUES 1) AS v(k) WHERE t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").filter("a = 1").project({"1"}).build());
  }

  // A value the query selects survives as a projected constant.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a, v.k FROM t JOIN (VALUES 1) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").filter("a = 1").project({"1", "1"}).build());
  }

  // A scalar-subquery equality propagates its constant into expressions above
  // the join.
  {
    auto plan = toSingleNodePlan("SELECT a + 1 FROM t WHERE a = (SELECT 1)");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").filter("a = 1").project({"2"}).build());
  }

  // A selected key becomes a literal while the query's output identities and
  // order stay fixed.
  {
    auto plan = toSingleNodePlan("SELECT a, b FROM t WHERE a = (SELECT 1)");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").filter("a = 1").project({"1", "b"}).build());
  }

  // A left join keeps the rows that match nothing.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a, v.k FROM t LEFT JOIN (VALUES 1) AS v(k) ON t.a = v.k");
    AXIOM_ASSERT_PLAN_V2(
        plan, matchScan("t").project({"a", "if(a = 1, 1, null) as k"}).build());
  }

  // An inequality against the one row restricts the other input too.
  {
    auto plan = toSingleNodePlan(
        "SELECT t.a FROM t JOIN (VALUES 1) AS v(k) ON t.a > v.k");
    AXIOM_ASSERT_PLAN_V2(plan, matchScan("t").filter("a > 1").build());
  }
}

// Repeated lookups into a one-row map share one materialized map.
TEST_P(JoinTest, mapJoin) {
  testConnector_->addTable("t", ROW("a", BIGINT()));

  auto matchMapProject = [&]() {
    return matchScan("t")
        .project([](const core::PlanNodePtr& node) {
          const auto& projections =
              node->as<core::ProjectNode>()->projections();
          ASSERT_EQ(projections.size(), 2);
          ASSERT_TRUE(projections[0]->isFieldAccessKind());
          EXPECT_TRUE(
              projections[0]
                  ->asUnchecked<core::FieldAccessTypedExpr>()
                  ->isInputColumn());
          EXPECT_TRUE(projections[1]->isConstantKind());
          EXPECT_EQ(projections[1]->type()->kind(), TypeKind::MAP);
        })
        .aliases({std::nullopt, "m"});
  };

  const std::string valuesClause =
      " (VALUES (sequence(1, 10000), sequence(10001, 20000))) ";

  const std::string lookupMap = fmt::format(
      "WITH lookup(m) AS (SELECT map(keys, map_values) FROM {} AS _(keys, map_values)) ",
      valuesClause);

  const std::string fromClause = " FROM t CROSS JOIN lookup";

  for (
      const auto& sql : {
          // Construct the same map independently in two result expressions.
          fmt::format(
              "WITH lookup(keys, map_values) AS {} "
              "SELECT a, map(keys, map_values)[a], map(keys, map_values)[a + 1]",
              valuesClause),
          // Refer twice to the map constructed by the CTE.
          lookupMap + "SELECT a, m[a], m[a + 1]",
          // Mix inline construction with an equivalent map from the CTE.
          fmt::format(
              "WITH lookup(keys, map_values) AS {}"
              "SELECT a, "
              "    map(sequence(1, 10000), sequence(10001, 20000))[a], "
              "    map(keys, map_values)[a + 1]",
              valuesClause),
      }) {
    const std::string query = sql + fromClause;
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchMapProject().project({"a", "m[a]", "m[a + 1]"}).build());

    const auto previousBytes = optimizerOptions_.maxDuplicatedLiteralBytes;
    SCOPE_EXIT {
      optimizerOptions_.maxDuplicatedLiteralBytes = previousBytes;
    };
    optimizerOptions_.maxDuplicatedLiteralBytes = 1LL << 30;
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan), matchScan("t").project().build());
  }

  {
    const auto logicalPlan = parseSelect(
        lookupMap + "SELECT m[a], transform(ARRAY[a + 1], x -> m[x]) " +
        fromClause);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchMapProject()
            .project({"m[a]", "transform(ARRAY[a + 1], x -> m[x])"})
            .build());
  }

  {
    const auto logicalPlan =
        parseSelect(lookupMap + "SELECT sum(m[a]), sum(m[a + 1])" + fromClause);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(logicalPlan),
        matchMapProject()
            .project({"m[a] AS x", "m[a + 1] AS y"})
            .singleAggregation({}, {"sum(x)", "sum(y)"})
            .build());
  }
}

// A join condition no row satisfies needs no join: an inner join produces
// nothing, and an outer join produces its preserved side alone.
TEST_P(JoinTest, neverMatchingCondition) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    auto plan = toSingleNodePlan(
        "SELECT t.a, u.y FROM t LEFT JOIN u ON t.a = u.x AND 1 = 2");
    AXIOM_ASSERT_PLAN_V2(plan, matchScan("t").project({"a", "null"}).build());
  }

  {
    auto plan =
        toSingleNodePlan("SELECT t.a FROM t JOIN u ON t.a = u.x AND 1 = 2");
    AXIOM_ASSERT_PLAN_V2(plan, matchValues().build());
  }
}

// An empty input the join does not preserve matches nothing, so the join
// reduces to its other input: outer joins pad with nulls, a semi-project mark
// is false, and an anti join keeps every row.
TEST_P(JoinTest, emptyNonPreservedInput) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("d", ROW({"x", "y"}, DOUBLE()));

  for (const auto& [query, projections] :
       std::vector<std::pair<std::string_view, std::vector<std::string>>>{
           {
               "SELECT t.a, v.y FROM t "
               "LEFT JOIN (SELECT * FROM u WHERE false) v ON t.a = v.x",
               {"a", "null"},
           },
           {
               "SELECT v.y, p.c FROM (SELECT a + 1 AS c FROM t) p "
               "LEFT JOIN (SELECT * FROM u WHERE false) v ON p.c = v.x",
               {"null", "a + 1 as c"},
           },
           {
               "SELECT t.a, v.y FROM (SELECT * FROM u WHERE false) v "
               "RIGHT JOIN t ON t.a = v.x",
               {"a", "null"},
           },
           {
               "SELECT t.a, v.y FROM t "
               "FULL JOIN (SELECT * FROM u WHERE false) v ON t.a = v.x",
               {"a", "null"},
           },
           {
               "SELECT t.a, t.a IN (SELECT x FROM u WHERE false) FROM t",
               {"a", "false"},
           },
           {
               "SELECT t.a FROM t "
               "WHERE t.a NOT IN (SELECT x FROM u WHERE false)",
               {},
           },
       }) {
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t").projectIf(!projections.empty(), projections).build());
  }

  {
    const auto query =
        "SELECT p.c + p.c AS twice "
        "FROM (SELECT rand() AS c FROM t) p "
        "WHERE p.c NOT IN (SELECT x FROM d WHERE false)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"rand() as c"})
            .project({"c + c as twice"})
            .build());
  }

  // Rewrites filters above the join that reference the eliminated input.
  {
    const auto query =
        "SELECT t.a FROM t "
        "LEFT JOIN (SELECT * FROM u WHERE false) v ON t.a = v.x "
        "WHERE v.y IS NULL";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(query), matchScan("t").build());
  }
}

// A cluster with more relations than a RelationSet can hold has no hypergraph
// to enumerate over, and keeps the query's own join order.
TEST_P(JoinTest, clusterLargerThanRelationSet) {
  if (!useV2_) {
    return;
  }

  constexpr int32_t kTables = 66;
  std::string query = "SELECT d0.a FROM d0";
  for (int32_t i = 0; i < kTables; ++i) {
    testConnector_->addTable(fmt::format("d{}", i), ROW({"a"}, BIGINT()));
    if (i > 0) {
      query += fmt::format(" LEFT JOIN d{0} ON d0.a = d{0}.a", i);
    }
  }

  EXPECT_NO_THROW(toSingleNodePlan(parseSelect(query)));
}

AXIOM_INSTANTIATE_V1_V2(JoinTest);

} // namespace
} // namespace facebook::axiom::optimizer

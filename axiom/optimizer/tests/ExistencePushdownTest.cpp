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

#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;

// Tests for the existence pushdown optimization described in
// docs/v1/ExistencePushdown.md.
class ExistencePushdownTest : public test::QueryTestBase,
                              public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    test::QueryTestBase::SetUp();
    useV2_ = GetParam();

    // Small table — the pushed table.
    testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()))
        ->setStats(
            100,
            {{"a", {.min = 1LL, .max = 100LL, .numDistinct = 100}},
             {"b", {.min = 1LL, .max = 100LL, .numDistinct = 100}},
             {"c", {.min = 1LL, .max = 100LL, .numDistinct = 100}}});
    // Large table — inside the GROUP BY subquery.
    testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()))
        ->setStats(
            10'000,
            {{"x", {.min = 1LL, .max = 10'000LL, .numDistinct = 10'000}},
             {"y", {.min = 1LL, .max = 10'000LL, .numDistinct = 10'000}},
             {"z", {.min = 1LL, .max = 10'000LL, .numDistinct = 10'000}}});
    // Another small table.
    testConnector_->addTable("r", ROW({"a", "b"}, BIGINT()))
        ->setStats(
            100,
            {{"a", {.min = 1LL, .max = 100LL, .numDistinct = 100}},
             {"b", {.min = 1LL, .max = 100LL, .numDistinct = 100}}});
    // Another small table for chain joins.
    testConnector_->addTable("s", ROW({"a", "b"}, BIGINT()))
        ->setStats(
            100,
            {{"a", {.min = 1LL, .max = 100LL, .numDistinct = 100}},
             {"b", {.min = 1LL, .max = 100LL, .numDistinct = 100}}});
    // Table for DerivedTable-as-other.
    testConnector_->addTable("v", ROW({"a", "b"}, BIGINT()))
        ->setStats(
            100,
            {{"a", {.min = 1LL, .max = 100LL, .numDistinct = 100}},
             {"b", {.min = 1LL, .max = 100LL, .numDistinct = 100}}});
  }

  void configureTestConnector() override {
    testConnector_->addTpchTables(/*scaleFactor=*/1.0);
  }

  using QueryTestBase::toSingleNodePlan;

  velox::core::PlanNodePtr toSingleNodePlan(const std::string& sql) {
    return QueryTestBase::toSingleNodePlan(parseSelect(sql));
  }
};

// --- Yes rows: pushdown should fire ---

// TODO: For each test that verifies pushdown, add a variant that does NOT
// trigger pushdown — e.g., different stats (pushed table is larger than the
// grouped table), or join on aggregate key instead of grouping key. This
// ensures the optimizer only pushes when it's beneficial.

// Row 1, 4, 8, 13.
TEST_P(ExistencePushdownTest, innerJoinGroupBy) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x, dt.cnt "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  //
  // TODO: The shuffle before aggregation is suboptimal. See the TODO in the
  // semiJoin test.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 5.
TEST_P(ExistencePushdownTest, semiJoin) {
  auto logicalPlan = parseSelect(
      "SELECT * FROM t "
      "WHERE t.b < 100 "
      "  AND a IN (SELECT x FROM u GROUP BY x HAVING COUNT(*) > 1)");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .filter("b < 100")
                     .hashJoin(
                         matchScan("u")
                             .hashJoin(
                                 matchScan("t").filter("b < 100"),
                                 core::JoinType::kLeftSemiFilter)
                             .singleAggregation({"x"}, {"count(*) as cnt"})
                             .filter("cnt > 1")
                             .project(),
                         core::JoinType::kLeftSemiFilter)
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  //
  // TODO: The shuffle before aggregation is suboptimal given the existence
  // pushdown reduces u from ~10K to ~100 rows. Gather + single aggregation
  // would be cheaper. The aggregation planner always repartitions by grouping
  // keys — it does not consider gather as an alternative when the input
  // cardinality is small.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("t")
          .filter("b < 100")
          .hashJoin(
              matchScan("u")
                  .hashJoin(
                      matchScan("t").filter("b < 100").broadcast(),
                      core::JoinType::kLeftSemiFilter)
                  .shuffle({"x"})
                  .localPartition({"x"})
                  .singleAggregation({"x"}, {"count(*) as cnt"})
                  .filter("cnt > 1")
                  .project()
                  .broadcast(),
              core::JoinType::kLeftSemiFilter)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 6.
TEST_P(ExistencePushdownTest, leftJoinDtIsOptional) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x, dt.cnt "
      "FROM t "
      "LEFT JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt "
      "  ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kRight)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kRight)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 9: pushed table is a DerivedTable (subquery).
// TODO: A more optimal plan would push dt2 as existence inside dt1's
// aggregation, filtering u before GROUP BY.
TEST_P(ExistencePushdownTest, otherIsDerivedTable) {
  auto logicalPlan = parseSelect(
      "SELECT dt1.x, dt1.cnt, dt2.a "
      "FROM (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt1 "
      "JOIN (SELECT DISTINCT a FROM v WHERE a < 10) dt2 ON dt1.x = dt2.a");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .filter("x < 10")
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("v").filter("a < 10").singleAggregation({"a"}, {}),
              core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher = matchScan("u")
                                .filter("x < 10")
                                .shuffle({"x"})
                                .localPartition({"x"})
                                .singleAggregation({"x"}, {"count(*) as cnt"})
                                .hashJoin(
                                    matchScan("v")
                                        .filter("a < 10")
                                        .shuffle({"a"})
                                        .localPartition({"a"})
                                        .singleAggregation({"a"}, {}),
                                    core::JoinType::kInner)
                                .project()
                                .gather()
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 10.
TEST_P(ExistencePushdownTest, chainJoin) {
  auto logicalPlan = parseSelect(
      "SELECT dt.cnt "
      "FROM (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt "
      "JOIN r ON dt.x = r.a "
      "JOIN s ON r.b = s.a "
      "WHERE r.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("r")
                  .filter("b < 100")
                  .hashJoin(
                      matchScan("s").aliases({"s_a"}).filter("s_a < 100"),
                      core::JoinType::kInner)
                  .project(),
              core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("r").filter("b < 100"), core::JoinType::kInner)
          .hashJoin(
              matchScan("s").aliases({"s_a"}).filter("s_a < 100"),
              core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("r")
                  .filter("b < 100")
                  .hashJoin(
                      matchScan("s")
                          .aliases({"s_a"})
                          .filter("s_a < 100")
                          .broadcast(),
                      core::JoinType::kInner)
                  .project()
                  .broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("r").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .hashJoin(
              matchScan("s").aliases({"s_a"}).filter("s_a < 100").broadcast(),
              core::JoinType::kInner)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 11: r and s pushed independently on different grouping keys.
TEST_P(ExistencePushdownTest, multipleTables) {
  auto logicalPlan = parseSelect(
      "SELECT r.a, s.a, dt.x, dt.y "
      "FROM r "
      "JOIN (SELECT x, y, COUNT(*) AS cnt FROM u GROUP BY x, y) dt "
      "  ON r.a = dt.x "
      "JOIN s ON s.a = dt.y "
      "WHERE r.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("s")
          .hashJoin(
              matchScan("u")
                  .hashJoin(
                      matchScan("r").filter("b < 100"),
                      core::JoinType::kLeftSemiFilter)
                  .hashJoin(matchScan("s"), core::JoinType::kLeftSemiFilter)
                  .singleAggregation({"x", "y"}, {}),
              core::JoinType::kInner)
          .hashJoin(matchScan("r").filter("b < 100"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("s")
          .hashJoin(
              matchScan("s")
                  .aliases({"s_a"})
                  .shuffle({"s_a"})
                  .hashJoin(
                      matchScan("u")
                          .hashJoin(
                              matchScan("r").filter("b < 100").broadcast(),
                              core::JoinType::kLeftSemiFilter)
                          .shuffle({"y"}),
                      core::JoinType::kRightSemiFilter)
                  .shuffle({"x", "y"})
                  .localPartition({"x", "y"})
                  .singleAggregation({"x", "y"}, {})
                  .broadcast(),
              core::JoinType::kInner)
          .hashJoin(
              matchScan("r").filter("b < 100").broadcast(),
              core::JoinType::kInner)
          .project()
          .gather()
          .project()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 12.
TEST_P(ExistencePushdownTest, partialPush) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, r.a, dt.x, dt.cnt "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt ON t.a = dt.x "
      "JOIN r ON dt.cnt = r.a "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  // No existence pushdown: dt.cnt (an aggregate result, not a grouping key)
  // is used in the join with r, so the aggregation cannot be deferred.
  auto matcher =
      matchScan("u")
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .hashJoin(matchScan("r"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .hashJoin(matchScan("r").broadcast(), core::JoinType::kInner)
          .project()
          .gather()
          .project()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 14.
TEST_P(ExistencePushdownTest, distinctSubquery) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x "
      "FROM t "
      "JOIN (SELECT DISTINCT x FROM u) dt ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {})
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  //
  // TODO: The shuffle before aggregation is suboptimal. See the TODO in the
  // semiJoin test.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {})
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 2.
TEST_P(ExistencePushdownTest, multiKeyJoin) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, t.b, dt.x, dt.y, dt.cnt "
      "FROM t "
      "JOIN (SELECT x, y, COUNT(*) AS cnt FROM u GROUP BY x, y) dt "
      "  ON t.a = dt.x AND t.b = dt.y "
      "WHERE t.c < 100");

  auto plan = toSingleNodePlan(logicalPlan);

  // Multi-key join existence is pushed down into plan.
  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("c < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x", "y"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").filter("c < 100"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("c < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x", "y"})
          .localPartition({"x", "y"})
          .singleAggregation({"x", "y"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("t").filter("c < 100").shuffle({"a", "b"}),
              core::JoinType::kInner)
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 3: pushdown fires even with non-equality filter — equality part is
// pushed, filter stays outside.
TEST_P(ExistencePushdownTest, joinWithFilter) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x, dt.cnt "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt "
      "  ON t.a = dt.x AND dt.x > t.b "
      "WHERE t.c < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("c < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").filter("c < 100"), core::JoinType::kInner)
          .filter("b < x")
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("c < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(
              matchScan("t").filter("c < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .filter("b < x")
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 7: no pushdown — DT is the preserved side of LEFT JOIN.
TEST_P(ExistencePushdownTest, leftJoinDtIsPreserved) {
  auto logicalPlan = parseSelect(
      "SELECT dt.x, dt.cnt, t.a "
      "FROM (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt "
      "LEFT JOIN t ON dt.x = t.a");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("u")
                     .singleAggregation({"x"}, {"count(*) as cnt"})
                     .hashJoin(matchScan("t"), core::JoinType::kLeft)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .hashJoin(matchScan("t").shuffle({"a"}), core::JoinType::kLeft)
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Row 16: join key matches window PARTITION BY — pushdown is valid.
// Correct plan has semijoin below the window, original join above.
TEST_P(ExistencePushdownTest, windowSubquery) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x, dt.rn "
      "FROM t "
      "JOIN ("
      "  SELECT x, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM u"
      ") dt ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100"), core::JoinType::kLeftSemiFilter)
          .window({"row_number() OVER (PARTITION BY x ORDER BY y)"})
          .project()
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .window({"row_number() OVER (PARTITION BY x ORDER BY y)"})
          .project()
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// No pushdown: LIMIT blocks it.
TEST_P(ExistencePushdownTest, limitOnFirstDt) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x LIMIT 10) dt "
      "  ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("t")
          .filter("b < 100")
          .hashJoin(
              matchScan("u").singleAggregation({"x"}, {}).finalLimit(0, 10),
              core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher = matchScan("t")
                                .filter("b < 100")
                                .hashJoin(
                                    matchScan("u")
                                        .shuffle({"x"})
                                        .localPartition({"x"})
                                        .singleAggregation({"x"}, {})
                                        .distributedLimit(0, 10)
                                        .broadcast(),
                                    core::JoinType::kInner)
                                .gather()
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

TEST_P(ExistencePushdownTest, orderByOnFirstDt) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x ORDER BY cnt) dt "
      "  ON t.a = dt.x "
      "WHERE t.b < 100");

  // The subquery's ORDER BY is dropped by the dead-sort optimization (the
  // outer join discards order), which unblocks existence pushdown.

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100"), core::JoinType::kLeftSemiFilter)
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .project()
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kLeftSemiFilter)
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .project()
          .hashJoin(
              matchScan("t").filter("b < 100").shuffle({"a"}),
              core::JoinType::kInner)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

TEST_P(ExistencePushdownTest, aggregateKey) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.cnt "
      "FROM t "
      "JOIN (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt ON t.a = dt.cnt "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  // No pushdown: join is on aggregate result (cnt), not grouping key.
  auto matcher =
      matchScan("u")
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .project()
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .shuffle({"x"})
          .localPartition({"x"})
          .singleAggregation({"x"}, {"count(*) as cnt"})
          .project()
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kInner)
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Pushed table is a DT with unnest. The join key on firstDt's side is a
// grouping key (valid). The unnest is inside the pushed table, not firstDt.
// TODO: A more optimal plan would push w as existence inside dt's
// aggregation, filtering u before GROUP BY.
TEST_P(ExistencePushdownTest, otherIsUnnestDerivedTable) {
  auto logicalPlan = parseSelect(
      "SELECT dt.x, dt.cnt, w.n "
      "FROM (SELECT x, COUNT(*) AS cnt FROM u GROUP BY x) dt "
      "JOIN ("
      "  SELECT DISTINCT n FROM t CROSS JOIN UNNEST(ARRAY[a, b]) AS v(n)"
      ") w ON dt.x = w.n");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("u")
                     .singleAggregation({"x"}, {"count(*) as cnt"})
                     .hashJoin(
                         matchScan("t")
                             .project({"array[a, b] as a"})
                             .unnest({}, {"a"})
                             .singleAggregation({"n"}, {}),
                         core::JoinType::kInner)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher = matchScan("u")
                                .shuffle({"x"})
                                .localPartition({"x"})
                                .singleAggregation({"x"}, {"count(*) as cnt"})
                                .hashJoin(
                                    matchScan("t")
                                        .project({"array[a, b] as a"})
                                        .unnest({}, {"a"})
                                        .partialAggregation({"n"}, {})
                                        .shuffle({"n"})
                                        .localPartition({"n"})
                                        .finalAggregation({"n"}, {}),
                                    core::JoinType::kInner)
                                .project()
                                .gather()
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

// Pushdown into a DT where the grouping key comes from unnest. The semijoin
// should filter the unnest output, not the unnest table itself.
// TODO: A more optimal plan would push r as existence below the aggregation,
// filtering unnested rows before GROUP BY.
TEST_P(ExistencePushdownTest, unnestGroupBy) {
  auto logicalPlan = parseSelect(
      "SELECT r.a, dt.n, dt.cnt "
      "FROM r "
      "JOIN ("
      "  SELECT n, COUNT(*) AS cnt "
      "  FROM t CROSS JOIN UNNEST(ARRAY[a, b, c]) AS v(n) "
      "  GROUP BY n"
      ") dt ON r.a = dt.n "
      "WHERE r.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("r")
                     .filter("b < 100")
                     .hashJoin(
                         matchScan("t").project().unnest().singleAggregation(
                             {"n"}, {"count(*) as cnt"}),
                         core::JoinType::kInner)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("r")
          .filter("b < 100")
          .hashJoin(
              matchScan("t")
                  .project()
                  .unnest()
                  .partialAggregation({"n"}, {"count(*) as cnt"})
                  .shuffle({"n"})
                  .localPartition({"n"})
                  .finalAggregation({"n"}, {"count(cnt) as cnt"})
                  .broadcast(),
              core::JoinType::kInner)
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

TEST_P(ExistencePushdownTest, unnestKey) {
  // Use a table with no stats to trigger the code path where
  // findReducingBushyJoins pushes the base table into the subquery DT.
  testConnector_->addTable("t_no_stats", ROW("a", INTEGER()));

  auto plan = toSingleNodePlan(
      "SELECT 1 FROM t_no_stats "
      "WHERE a IN ("
      "  SELECT n "
      "  FROM (VALUES (ARRAY[1, 2]), (ARRAY[3])) AS w(numbers) "
      "  CROSS JOIN UNNEST(numbers) AS v(n)"
      ")");

  // The join key 'n' resolves to an unnest table column. Pushdown is skipped.
  // The plan has a semi-join between t_no_stats and the unnest output.
  auto matcher = matchScan("t_no_stats")
                     .hashJoin(
                         core::PlanMatcherBuilder{}.values().unnest(),
                         core::JoinType::kLeftSemiFilter)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);
}

// No PARTITION BY — pushdown below window is invalid. Join must stay above.
TEST_P(ExistencePushdownTest, windowNonPartitionKey) {
  auto logicalPlan = parseSelect(
      "SELECT t.a, dt.x, dt.rn "
      "FROM t "
      "JOIN ("
      "  SELECT x, ROW_NUMBER() OVER (ORDER BY y) AS rn FROM u"
      ") dt ON t.a = dt.x "
      "WHERE t.b < 100");

  // Single-node plan.
  auto plan = toSingleNodePlan(logicalPlan);

  // No pushdown: window has no PARTITION BY. Join stays above window.
  auto matcher =
      matchScan("u")
          .window({"row_number() OVER (ORDER BY y)"})
          .project()
          .hashJoin(matchScan("t").filter("b < 100"), core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);

  // Distributed plan.
  //
  // Window has no PARTITION BY, so all data must be gathered to a single
  // worker before the window function can execute.
  auto distributedPlan = planVelox(logicalPlan);

  auto distributedMatcher =
      matchScan("u")
          .gather()
          .localGather()
          .window({"row_number() OVER (ORDER BY y)"})
          .project()
          .hashJoin(
              matchScan("t").filter("b < 100").broadcast(),
              core::JoinType::kInner)
          .project()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(distributedPlan.plan, distributedMatcher);
}

TEST_P(ExistencePushdownTest, functionOfGroupingKey) {
  // Column grouping key (GROUP BY x): pushdown fires.
  {
    auto plan = toSingleNodePlan(
        "SELECT 1 "
        "FROM t "
        "LEFT JOIN ("
        "  SELECT DISTINCT x, y FROM u"
        ") dt ON abs(dt.x) = abs(t.a)");

    // Semi-join pushdown fires — abs(dt.x) resolves to abs(u.x) which
    // references a valid pushdown column (grouping key x).
    auto matcher = matchScan("t")
                       .project({"abs(a)"})
                       .hashJoin(
                           matchScan("u")
                               .project()
                               .hashJoin(
                                   matchScan("t").project(),
                                   core::JoinType::kLeftSemiFilter)
                               .singleAggregation({"x", "y"}, {})
                               .project()
                               .project(),
                           core::JoinType::kLeft)
                       .project()
                       .build();
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // Expression grouping key (GROUP BY abs(x)): pushdown skipped.
  {
    auto plan = toSingleNodePlan(
        "SELECT 1 "
        "FROM t "
        "LEFT JOIN ("
        "  SELECT DISTINCT x + 2 AS x, y FROM u"
        ") dt ON abs(dt.x) = abs(t.a)");

    // No semi-join — reversed LEFT JOIN (RIGHT JOIN with u as probe).
    auto matcher =
        matchScan("u")
            .project({"x + 2 as p", "y"})
            .singleAggregation({"p", "y"}, {})
            .project()
            .project()
            .hashJoin(
                matchScan("t").project({"abs(a)"}), core::JoinType::kRight)
            .project()
            .build();
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

// Join key is a function of a non-grouping key (aggregate output). The
// existence pushdown must not push a semi-join below the aggregation on
// a non-grouping column — the aggregation changes the row set, so filtering
// by an aggregate output before aggregation is invalid.
TEST_P(ExistencePushdownTest, functionOfAggregate) {
  auto plan = toSingleNodePlan(
      "SELECT 1 "
      "FROM t "
      "LEFT JOIN ("
      "  SELECT x, COUNT(*) AS cnt FROM u GROUP BY x"
      ") dt ON abs(dt.cnt) = abs(t.a)");

  // No semi-join pushdown — reversed LEFT JOIN (RIGHT JOIN with u as probe).
  auto matcher = matchScan("u")
                     .singleAggregation({"x"}, {"count(*) as cnt"})
                     .project()
                     .project()
                     .hashJoin(matchScan("t").project(), core::JoinType::kRight)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN_V1(plan, matcher);
}

// A subquery's input is reduced to the rows whose keys the outer query reads
// before the subquery is joined.
TEST_P(ExistencePushdownTest, subquery) {
  // A correlated IN with a non-equality condition in the SELECT list is a
  // null-aware semi-project join with an extra filter. t is small and u large,
  // which favors building on t, but the join stays a left join: Velox does not
  // support a null-aware right semi-project join with an extra filter.
  {
    auto query = "SELECT t.a IN (SELECT u.x FROM u WHERE u.y < t.b) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(
        plan,
        matchScan("t")
            .hashJoin(
                matchScan("u").hashJoin(
                    matchScan("t"), core::JoinType::kLeftSemiFilter),
                core::JoinType::kLeftSemiProject,
                {.nullAware = true})
            .project()
            .build());
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoin(
                matchScan("u"),
                core::JoinType::kLeftSemiProject,
                {.nullAware = true})
            .project()
            .build());
  }

  // A correlated scalar subquery in a LEFT JOIN's ON clause, reading the
  // null-supplying side.
  {
    auto query =
        "SELECT * "
        "FROM nation n "
        "LEFT JOIN region r ON r.r_regionkey = n.n_regionkey "
        "  AND r.r_regionkey > "
        "    (SELECT count(*) FROM supplier s "
        "     WHERE s.s_nationkey = r.r_regionkey)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN_V1(
        toSingleNodePlan(query),
        matchScan("nation")
            .hashJoin(
                matchScan("region")
                    .hashJoin(
                        matchScan("supplier")
                            .hashJoin(
                                matchScan("region"),
                                core::JoinType::kLeftSemiFilter)
                            .singleAggregation({"s_nationkey"}, {"count(*)"})
                            .project(),
                        core::JoinType::kLeft)
                    .filter()
                    .project(),
                core::JoinType::kLeft)
            .build());
  }
}

AXIOM_INSTANTIATE_V1_V2(ExistencePushdownTest);

} // namespace
} // namespace facebook::axiom::optimizer

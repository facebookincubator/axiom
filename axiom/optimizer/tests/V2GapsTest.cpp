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

// Queries for which v2 produces a worse plan than v1. Each test pins v1's plan
// and says what v2 does instead; under v2 the query only has to plan. The fix
// that closes a gap moves the test to the v2-only suite for its topic with a
// plain pin. Existence pushdown has its own suite, ExistencePushdownTest.
class V2GapsTest : public test::QueryTestBase,
                   public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    useV2_ = GetParam();
    test::QueryTestBase::SetUp();
  }

  void configureTestConnector() override {
    testConnector_->addTpchTables(/*scaleFactor=*/1.0);
  }
};

// A filter on one column of an equivalence class reaches the columns of every
// table in it. v2 filters u.x but not v.k.
TEST_P(V2GapsTest, impliedFilterThroughChain) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(1'000, {{"x", {.numDistinct = 100}}});
  testConnector_->addTable("v", ROW({"k", "m"}, BIGINT()))
      ->setStats(100, {{"k", {.numDistinct = 100}}});

  AXIOM_ASSERT_PLAN_V1(
      toSingleNodePlan(parseSelect(
          "SELECT * FROM t, u, v "
          "WHERE t.a = u.x AND u.x = v.k AND t.a = 5")),
      matchScan("u")
          .filter("x = 5")
          .hashJoin(matchScan("t").filter("a = 5"), core::JoinType::kInner)
          .hashJoin(matchScan("v").filter("k = 5"), core::JoinType::kInner)
          .build());
}

// Decorrelating a scalar subquery correlated by an equality and a non-equality
// condition probes with the outer rows, which keep the order of their unique
// ids, so the aggregation by id streams. v2 builds on the outer rows and
// aggregates by hash.
TEST_P(V2GapsTest, streamingAggregationAfterDecorrelation) {
  AXIOM_ASSERT_PLAN_V1(
      toSingleNodePlan(parseSelect(
          "SELECT r_name FROM region "
          "WHERE (SELECT count(*) FROM nation "
          "       WHERE n_regionkey = r_regionkey "
          "         AND length(n_name) < length(r_name)) > 3")),
      matchScan("region")
          .assignUniqueId("unique_id")
          .hashJoin(
              matchScan("nation").project(
                  {"true as marker", "n_name", "n_regionkey"}),
              core::JoinType::kLeft)
          .streamingAggregation(
              {"unique_id"},
              {
                  "count(*) filter (where marker) as cnt",
                  "arbitrary(r_regionkey)",
                  "arbitrary(r_name)",
              })
          .filter("cnt > 3")
          .project()
          .build());
}

// An aggregation whose input has about as many rows as groups runs in one step:
// a partial step would not shrink its input. v2 adds a partial step regardless
// of the number of groups.
TEST_P(V2GapsTest, partialAggregationWithoutReduction) {
  // UNION DISTINCT of two constant rows.
  {
    auto query = "SELECT 1 AS k UNION SELECT 2";
    SCOPED_TRACE(query);

    // TODO: The localPartition({"k"}) right after the round-robin local merge
    // from UNION ALL is a redundant hash repartition.
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(
        planVelox(parseSelect(query)).plan,
        matchValues()
            .project()
            .localPartition(matchValues().project())
            .localPartition({"k"})
            .singleAggregation({"k"}, {})
            .build());
  }

  // UNION DISTINCT of two unique keys.
  {
    auto query =
        "SELECT k "
        "FROM (SELECT n_nationkey AS k FROM nation "
        "  UNION SELECT r_regionkey AS k FROM region) "
        "WHERE k > rand()";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(
        planVelox(parseSelect(query)).plan,
        matchScan("nation")
            .project({"n_nationkey as k"})
            .localPartition(matchScan("region").project({"r_regionkey as k"}))
            .distributedSingleAggregation({"k"}, {})
            .filter("k::double > rand()")
            .gather()
            .build());
  }
}

AXIOM_INSTANTIATE_V1_V2(V2GapsTest);

} // namespace
} // namespace facebook::axiom::optimizer

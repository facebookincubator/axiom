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

AXIOM_INSTANTIATE_V1_V2(V2GapsTest);

} // namespace
} // namespace facebook::axiom::optimizer

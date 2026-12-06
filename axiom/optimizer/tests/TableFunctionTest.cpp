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

#include <gtest/gtest.h>
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;

// Plans of table function calls (logical_plan::test::TestTableFunctions). The
// calls' results are checked in sql/tableFunction.sql.
class TableFunctionTest : public test::QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable("t", ROW("a", BIGINT()));
    testConnector_->addTable("e", ROW({"src", "dst"}, BIGINT()));
  }
};

// A function that reads its table argument twice plans two reads of it.
TEST_F(TableFunctionTest, tableReadTwice) {
  auto logicalPlan = parseSelect(
      "SELECT * FROM TABLE(above_then_all(TABLE(SELECT a AS k FROM t), 5))");
  auto matcher =
      matchScan("t")
          .filter("a > 5")
          .project({"a AS k"})
          .localPartition(matchScan("t").aliases({"a2"}).project({"a2 AS k"}))
          .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
}

// A function that expands into a loop plans a FixedPointNode. The anchor is
// one row, so the loop runs on one task, and the edges it joins are gathered
// to it.
TEST_F(TableFunctionTest, loop) {
  auto logicalPlan =
      parseSelect("SELECT * FROM TABLE(reachable(TABLE(e), source => 1))");
  auto makeMatcher = [](bool distributed) {
    return matchFixedPoint(
               startFixedPoint("reached")
                   .outputState(/*append=*/true, matchValues())
                   .hashTableState(matchScan("e").gatherIf(distributed))
                   .plan(matchDelta("reached", {"vertex"})
                             .stateHashJoin({"vertex"})
                             .project({"dst"})))
        .singleAggregationIf(!distributed, {"vertex"}, {})
        .localAggregationIf(distributed, {"vertex"}, {})
        .build();
  };
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), makeMatcher(false));
  AXIOM_ASSERT_DISTRIBUTED_PLAN(planVelox(logicalPlan).plan, makeMatcher(true));
}

} // namespace
} // namespace facebook::axiom::optimizer

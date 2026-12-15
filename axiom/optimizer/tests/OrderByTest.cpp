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

#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

// Verifies which ORDER BYs survive optimization and which values they sort.
// Most plans are built with PlanBuilder so that the operator sequence under
// test reaches the optimizer unchanged.
class OrderByTest : public test::QueryTestBase {
 protected:
  lp::PlanBuilder scan(const std::string& tableName) {
    auto context = makeContext();
    return lp::PlanBuilder(context).tableScan(tableName);
  }
};

TEST_F(OrderByTest, lastOrderByWins) {
  auto plan = scan("nation").orderBy({"n_nationkey"}).orderBy({"n_name desc"});

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan.build()),
      matchScan("nation").orderBy({"n_name DESC NULLS LAST"}).build());
}

TEST_F(OrderByTest, aggregationDropsPrecedingOrderBy) {
  auto plan = scan("nation")
                  .orderBy({"n_nationkey"})
                  .aggregate({"n_name"}, {"count(1)"})
                  .orderBy({"n_name desc"});

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan.build()),
      matchScan("nation")
          .singleAggregation({"n_name"}, {"count(1)"})
          .orderBy({"n_name DESC NULLS LAST"})
          .build());
}

TEST_F(OrderByTest, orderByOfUnreadRowsDrops) {
  // Nothing reads a column of the ordered rows, so their order cannot be
  // observed: `SELECT 1 FROM t ORDER BY x` is `SELECT 1 FROM t`.
  auto plan = scan("nation").orderBy({"n_nationkey"}).project({"1 as one"});

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan.build()),
      matchScan("nation").project({"1 as one"}).build());
}

TEST_F(OrderByTest, constantOrderBy) {
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(
          parseSelect("SELECT n_name FROM nation ORDER BY length('xx')")),
      matchScan("nation").build());
}

TEST_F(OrderByTest, unreadTopN) {
  // Nothing reads a column of the rows an ORDER BY with LIMIT keeps, so only
  // their count is observable, and a plain limit keeps the same count.
  auto plan = scan("nation")
                  .orderBy({"n_nationkey"})
                  .limit(3)
                  .aggregate({}, {"count(1)"});

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan.build()),
      matchScan("nation")
          .finalLimit(0, 3)
          .singleAggregation({}, {"count(1)"})
          .build());
}

// A sort stores its input rows. A subfield, or a fixed-width value computed
// from a variable-width column, stays computed below the sort when the column
// then drops, so the sort carries the value. Any other value is computed above
// the sort, which carries the columns it reads.
TEST_F(OrderByTest, narrowInputs) {
  testConnector_->addTable(
      "t", ROW({{"k", BIGINT()}, {"m", MAP(BIGINT(), ARRAY(BIGINT()))}}));

  // The sort carries 'a' and 'b'.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT k, a, b "
          "FROM (SELECT k, cardinality(m) AS a, m[1] AS b FROM t) "
          "ORDER BY k")),
      matchScan("t")
          .project({"k", "cardinality(m) as a", "m[1] as b"})
          .orderBy({"k"})
          .build());

  // 'c' can be wider than 'm' and keeps 'm', so the sort carries 'm'.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT k, a, c "
          "FROM (SELECT k, cardinality(m) AS a, repeat(m, 3) AS c FROM t) "
          "ORDER BY k")),
      matchScan("t")
          .orderBy({"k"})
          .project({"k", "cardinality(m) as a", "repeat(m, 3) as c"})
          .build());
}

} // namespace
} // namespace facebook::axiom::optimizer

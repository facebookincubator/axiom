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
#include "axiom/optimizer/tests/HiveQueriesTestBase.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class FilterPushdownTest : public test::HiveQueriesTestBase,
                           public ::testing::WithParamInterface<bool> {
 protected:
  static const inline std::string kDefaultSchema{
      connector::hive::LocalHiveConnectorMetadata::kDefaultSchema};

  void SetUp() override {
    useV2_ = GetParam();
    test::HiveQueriesTestBase::SetUp();
  }

  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    createTpchTables(
        {velox::tpch::Table::TBL_NATION,
         velox::tpch::Table::TBL_REGION,
         velox::tpch::Table::TBL_ORDERS});
  }

  static lp::PlanBuilder::Context makeContext() {
    return QueryTestBase::makeContext(exec::test::kHiveConnectorId);
  }
};

TEST_P(FilterPushdownTest, throughAggregation) {
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("orders")
                         .aggregate({"o_custkey"}, {"sum(o_totalprice) as a0"})
                         .filter("o_custkey < 100 and a0 > 200.0")
                         .build();

  {
    auto plan = toSingleNodePlan(logicalPlan);
    auto matcher = matchHiveScan("orders", test::lt("o_custkey", (int64_t)100))
                       .singleAggregation()
                       .filter("a0 > 200.0")
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  runner::test::DistributedPlanBuilder reference(
      MultiFragmentPlan::Options::singleNode(),
      std::make_shared<core::PlanNodeIdGenerator>());
  hiveScan(reference, "orders", getSchema("orders"))
      .singleAggregation({"o_custkey"}, {"sum(o_totalprice)"})
      .filter("o_custkey < 100 and a0 > 200.0");

  checkSame(logicalPlan, *reference.build());

  // The same split happens when the predicates arrive as separate filters:
  // the one over grouping keys moves down, and the rest are combined above.
  {
    auto separateFilters = lp::PlanBuilder(makeContext())
                               .tableScan("nation")
                               .aggregate({"n_name"}, {"count(1) as cnt"})
                               .filter("n_name > 'a'")
                               .filter("cnt > 10")
                               .filter("length(n_name) < cnt")
                               .build();

    auto plan = toSingleNodePlan(separateFilters);
    auto matcher = matchHiveScan("nation", test::gt("n_name", std::string("a")))
                       .singleAggregation({"n_name"}, {"count(1) as cnt"})
                       .filter("cnt > 10 and cnt > length(n_name)")
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// A filter the connector accepts and that makes a primary key column constant
// leaves the rest of the key unique: grouping by it streams, without an
// exchange.
TEST_P(FilterPushdownTest, constantPrimaryKeyColumn) {
  if (!useV2_) {
    return;
  }

  auto definition =
      connector::TableDefinition::create(ROW({"k1", "k2", "g"}, BIGINT()), {});
  definition.primaryKey = {"k1", "k2"};
  createEmptyTable("v", std::move(definition));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("v")
                         .filter("k2 = 1")
                         .aggregate({"k1", "g"}, {"count(*)"})
                         .build();

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("v", test::eq("k2", (int64_t)1))
          .streamingAggregation({"k1", "g"}, {"count(*)"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchHiveScan("v", test::eq("k2", (int64_t)1))
          .streamingAggregation({"k1", "g"}, {"count(*)"})
          .gather()
          .build());
}

TEST_P(FilterPushdownTest, redundantCast) {
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("nation")
                         .filter("cast(n_nationkey as bigint) < 10")
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);
  auto matcher =
      matchHiveScan("nation", test::lt("n_nationkey", (int64_t)10)).build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(FilterPushdownTest, distinctFromDomain) {
  auto assertFilter = [&](const std::string& predicate,
                          std::unique_ptr<common::Filter> filter,
                          const std::vector<std::string>& projections = {}) {
    SCOPED_TRACE(predicate);
    auto plan = toSingleNodePlan(
        parseSelect(fmt::format("SELECT * FROM orders WHERE {}", predicate)));
    auto matcher =
        matchHiveScan(
            "orders",
            common::test::singleSubfieldFilter("o_orderkey", std::move(filter)))
            .projectIf(useV2_ && !projections.empty(), projections)
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  };

  assertFilter("o_orderkey IS DISTINCT FROM NULL", common::Filter::isNotNull());
  assertFilter(
      "o_orderkey IS NOT DISTINCT FROM NULL", common::Filter::isNull());
  assertFilter(
      "o_orderkey IS DISTINCT FROM 1", common::Filter::notEqual(1, true));
  assertFilter(
      "o_orderkey IS NOT DISTINCT FROM 1",
      common::Filter::equal(1),
      {"1",
       "o_custkey",
       "o_orderstatus",
       "o_totalprice",
       "o_orderdate",
       "o_orderpriority",
       "o_clerk",
       "o_shippriority",
       "o_comment"});
}

TEST_P(FilterPushdownTest, throughJoin) {
  auto startMatcher = [](const auto& tableName) {
    return matchHiveScan(tableName);
  };

  // Filter uses columns from both sides of the join, so it cannot move below
  // it. v1 evaluates it in a Filter above the join; v2 evaluates it in the join
  // itself. 'joinFilter' is the predicate as v2 normalizes it.
  for (const auto& [filter, joinFilter] :
       std::vector<std::pair<const char*, const char*>>{
           {"length(n_name) < length(r_name)",
            "length(n_name) < length(r_name)"},
           {"cardinality(filter(array[n_name], n -> n = r_name)) > 0",
            "cardinality(filter(array[n_name], n -> r_name = n)) > 0"},
       }) {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder(ctx)
            .from({"nation", "region"})
            .filter(fmt::format("n_nationkey = r_regionkey and {}", filter))
            .aggregate({}, {"count(*)"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = startMatcher("nation")
                       .hashJoin(
                           startMatcher("region"),
                           velox::core::JoinType::kInner,
                           {.filter = useV2_ ? joinFilter : ""})
                       .filterIf(!useV2_)
                       .aggregation()
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Filter uses columns from only one sides of the join. Expected to be pushed
  // down below the join.
  {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder(ctx)
            .from({"nation", "region"})
            .filter("n_nationkey = r_regionkey and n_nationkey < 10")
            .aggregate({}, {"count(*)"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        matchHiveScan("nation", test::lt("n_nationkey", (int64_t)10))
            .hashJoin(startMatcher("region"), velox::core::JoinType::kInner)
            .aggregation()
            .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder(ctx)
            .from({"nation", "region"})
            .filter("n_nationkey = r_regionkey and r_regionkey < 10")
            .aggregate({}, {"count(*)"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        startMatcher("nation")
            .hashJoin(
                matchHiveScan("region", test::lt("r_regionkey", (int64_t)10)),
                velox::core::JoinType::kInner)
            .aggregation()
            .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Filter on a join key propagates to the other side via the equivalence.
  {
    auto ctx = makeContext();
    auto logicalPlan =
        lp::PlanBuilder(ctx)
            .from({"nation", "region"})
            .filter("n_regionkey = r_regionkey AND n_regionkey = 1")
            .aggregate({}, {"count(*)"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        matchHiveScan("nation", test::eq("n_regionkey", (int64_t)1))
            .hashJoin(
                matchHiveScan("region", test::eq("r_regionkey", (int64_t)1)),
                velox::core::JoinType::kInner)
            .aggregation()
            .build();

    // TODO: Assert the V2 plan after transitive inference propagates the
    // filter across the join equality.
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // A filter above the join that fixes one side's key expression to a constant
  // moves to the other side as a filter on its key, and the join keeps no key.
  {
    auto logicalPlan = parseSelect(
        "SELECT count(*) "
        "FROM nation "
        "JOIN (SELECT r_regionkey, r_regionkey + 1 AS k FROM region) r "
        "  ON n_regionkey = r.k "
        "WHERE r.r_regionkey = 1");

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        matchHiveScan("nation", test::eq("n_regionkey", (int64_t)2))
            .nestedLoopJoin(
                matchHiveScan("region", test::eq("r_regionkey", (int64_t)1)),
                velox::core::JoinType::kInner)
            .aggregation()
            .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// Duplicate literals in an IN list should be deduplicated.
TEST_P(FilterPushdownTest, inListWithDuplicates) {
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("nation")
                         .filter("n_nationkey in (5, 5)")
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);
  auto matcher =
      matchHiveScan("nation", test::eq("n_nationkey", 5LL))
          .projectIf(useV2_, {"5", "n_name", "n_regionkey", "n_comment"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Verify that OR with a disjunct that is fully subsumed by extracted common
// factors does not crash. E.g. A OR (A AND B): the first disjunct is fully
// subsumed, leaving an empty residual. The result should be just A.
TEST_P(FilterPushdownTest, orWithSubsumedDisjunct) {
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("nation")
                         .filter(
                             "(n_regionkey = 1) OR "
                             "(n_regionkey = 1 AND n_name like 'A%')")
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);
  auto matcher =
      matchHiveScan("nation", test::eq("n_regionkey", 1LL))
          .projectIf(useV2_, {"n_nationkey", "n_name", "1", "n_comment"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Verify that multi-table OR filter with per-table extraction preserves the
// cross-combination filter.
TEST_P(FilterPushdownTest, multiTableOrFilter) {
  auto ctx = makeContext();
  auto logicalPlan = lp::PlanBuilder(ctx)
                         .from({"nation", "region"})
                         .filter(
                             "n_regionkey = r_regionkey AND "
                             "((n_name = 'FRANCE' AND r_name = 'EUROPE') OR "
                             "(n_name = 'JAPAN' AND r_name = 'ASIA'))")
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);
  constexpr auto kCrossFilter =
      "(n_name = 'FRANCE' AND r_name = 'EUROPE') OR "
      "(n_name = 'JAPAN' AND r_name = 'ASIA')";
  auto matcher =
      matchHiveScan("nation", test::in("n_name", {"FRANCE", "JAPAN"}))
          .hashJoin(
              matchHiveScan("region", test::in("r_name", {"ASIA", "EUROPE"})),
              velox::core::JoinType::kInner,
              {.filter = useV2_ ? kCrossFilter : ""})
          .filterIf(!useV2_, kCrossFilter)
          // TODO: Eliminate the V2 output-key reconstruction Project.
          .projectIf(useV2_)
          .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Two base-column predicates (a <> 0 and c = 5) are evaluated below the cross
// join, on the Values(t) side.
TEST_P(FilterPushdownTest, belowSingleRowSubqueryCrossJoin) {
  auto plan = toSingleNodePlan(
      "WITH t AS (SELECT * FROM (VALUES (0, 5), (1, 5), (2, 99)) AS _(a, c)), "
      "     u AS (SELECT * FROM (VALUES (10)) AS _(b)) "
      "SELECT (SELECT max(b) FROM u) / a AS pt "
      "FROM t WHERE a <> 0 AND c = 5 GROUP BY 1 "
      "HAVING (SELECT max(b) FROM u) / a > 1");

  auto matcher = matchValues(ROW({"a", "c"}, INTEGER()))
                     .filter("neq(a, 0) AND eq(c, 5)")
                     .nestedLoopJoinInner(
                         matchValues().singleAggregation(),
                         useV2_ ? "gt(divide(max, a), 1)" : "")
                     .filterIf(!useV2_)
                     .project()
                     .singleAggregation()
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

AXIOM_INSTANTIATE_V1_V2(FilterPushdownTest);

} // namespace
} // namespace facebook::axiom::optimizer

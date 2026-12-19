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

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class FilterPushdownTest : public test::HiveQueriesTestBase {
 protected:
  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    createTpchTables(
        {velox::tpch::Table::TBL_NATION,
         velox::tpch::Table::TBL_REGION,
         velox::tpch::Table::TBL_ORDERS});
  }
};

TEST_F(FilterPushdownTest, throughAggregation) {
  {
    const std::string query =
        "SELECT * "
        "FROM ("
        "  SELECT o_custkey, sum(o_totalprice) AS a0 "
        "  FROM orders "
        "  GROUP BY o_custkey) "
        "WHERE o_custkey < 100 AND a0 > 200.0";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("orders", test::lt("o_custkey", (int64_t)100))
            .singleAggregation({"o_custkey"}, {"sum(o_totalprice) as a0"})
            .filter("a0 > 200.0")
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(parseSelect(query)),
        matchHiveScan("orders", test::lt("o_custkey", (int64_t)100))
            .distributedAggregation({"o_custkey"}, {"sum(o_totalprice) as a0"})
            .filter("a0 > 200.0")
            .gather()
            .build());
  }

  // The same split happens when the predicates arrive as separate filters:
  // the one over grouping keys moves down, and the rest are combined above.
  {
    auto logicalPlan =
        lp::PlanBuilder(makeContext(exec::test::kHiveConnectorId))
            .tableScan("nation")
            .aggregate({"n_name"}, {"count(1) as cnt"})
            .filter("n_name > 'a'")
            .filter("cnt > 10")
            .filter("length(n_name) < cnt")
            .build();

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchHiveScan("nation", test::gt("n_name", std::string("a")))
            .singleAggregation({"n_name"}, {"count(1) as cnt"})
            .filter("cnt > 10 and cnt > length(n_name)")
            .build());
  }
}

// A filter the connector accepts and that makes a primary key column constant
// leaves the rest of the key unique: grouping by it streams, without an
// exchange.
TEST_F(FilterPushdownTest, constantPrimaryKeyColumn) {
  auto definition =
      connector::TableDefinition::create(ROW({"k1", "k2", "g"}, BIGINT()), {});
  definition.primaryKey = {"k1", "k2"};
  createEmptyTable("v", std::move(definition));

  const auto logicalPlan =
      parseSelect("SELECT k1, g, count(*) FROM v WHERE k2 = 1 GROUP BY k1, g");

  auto matcher = matchHiveScan("v", test::eq("k2", (int64_t)1))
                     .streamingAggregation({"k1", "g"}, {"count(*)"});

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      planVelox(logicalPlan).plan, matcher.gather().build());
}

TEST_F(FilterPushdownTest, redundantCast) {
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(
          "SELECT * FROM nation WHERE cast(n_nationkey AS bigint) < 10"),
      matchHiveScan("nation", test::lt("n_nationkey", (int64_t)10)).build());
}

TEST_F(FilterPushdownTest, distinctFromDomain) {
  auto assertFilter = [&](const std::string& predicate,
                          std::unique_ptr<common::Filter> filter,
                          const std::vector<std::string>& projections = {}) {
    SCOPED_TRACE(predicate);
    auto matcher =
        matchHiveScan(
            "orders",
            common::test::singleSubfieldFilter("o_orderkey", std::move(filter)))
            .projectIf(!projections.empty(), projections)
            .build();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(
            fmt::format("SELECT * FROM orders WHERE {}", predicate))),
        matcher);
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

TEST_F(FilterPushdownTest, throughJoin) {
  // Filter uses columns from both sides of the join, so it cannot move below
  // it. The join evaluates it. 'joinFilter' is the predicate as the optimizer
  // normalizes it.
  for (const auto& [filter, joinFilter] :
       std::vector<std::pair<const char*, const char*>>{
           {"length(n_name) < length(r_name)",
            "length(n_name) < length(r_name)"},
           {"cardinality(filter(array[n_name], n -> n = r_name)) > 0",
            "cardinality(filter(array[n_name], n -> r_name = n)) > 0"},
       }) {
    const std::string query = fmt::format(
        "SELECT count(*) "
        "FROM nation, region "
        "WHERE n_nationkey = r_regionkey AND {}",
        filter);
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("nation")
            .hashJoin(
                matchHiveScan("region"),
                velox::core::JoinType::kInner,
                {.filter = joinFilter})
            .aggregation()
            .build());
  }

  // Filter uses columns from only one side of the join. Expected to be pushed
  // down below the join.
  {
    const std::string query =
        "SELECT count(*) "
        "FROM nation, region "
        "WHERE n_nationkey = r_regionkey AND n_nationkey < 10";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("nation", test::lt("n_nationkey", (int64_t)10))
            .hashJoin(matchHiveScan("region"), velox::core::JoinType::kInner)
            .aggregation()
            .build());
  }

  {
    const std::string query =
        "SELECT count(*) "
        "FROM nation, region "
        "WHERE n_nationkey = r_regionkey AND r_regionkey < 10";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("nation")
            .hashJoin(
                matchHiveScan("region", test::lt("r_regionkey", (int64_t)10)),
                velox::core::JoinType::kInner)
            .aggregation()
            .build());
  }

  // Filter on a join key propagates to the other side via the equivalence.
  {
    const std::string query =
        "SELECT count(*) "
        "FROM nation, region "
        "WHERE n_regionkey = r_regionkey AND n_regionkey = 1";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("nation", test::eq("n_regionkey", (int64_t)1))
            .hashJoin(
                matchHiveScan("region", test::eq("r_regionkey", (int64_t)1)),
                velox::core::JoinType::kInner)
            .aggregation()
            .build());
  }

  // Two equalities share a key. Together they imply a filter on one input, and
  // the join keeps one of them as its key.
  {
    const std::string query =
        "SELECT count(*) FROM nation a, nation b "
        "WHERE a.n_nationkey = b.n_nationkey "
        "AND a.n_nationkey = b.n_regionkey";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchHiveScan("nation")
            .aliases({"a_key"})
            .hashJoin(
                matchHiveScan("nation", {}, "n_nationkey = n_regionkey")
                    .aliases({"b_key"}),
                velox::core::JoinType::kInner,
                {.keys = {{"a_key = b_key"}}})
            .aggregation()
            .build());
  }
}

// Duplicate literals in an IN list should be deduplicated.
TEST_F(FilterPushdownTest, inListWithDuplicates) {
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan("SELECT * FROM nation WHERE n_nationkey IN (5, 5)"),
      matchHiveScan("nation", test::eq("n_nationkey", 5LL))
          .project({"5", "n_name", "n_regionkey", "n_comment"})
          .build());
}

// Verify that OR with a disjunct that is fully subsumed by extracted common
// factors does not crash. E.g. A OR (A AND B): the first disjunct is fully
// subsumed, leaving an empty residual. The result should be just A.
TEST_F(FilterPushdownTest, orWithSubsumedDisjunct) {
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(
          "SELECT * "
          "FROM nation "
          "WHERE (n_regionkey = 1) OR (n_regionkey = 1 AND n_name LIKE 'A%')"),
      matchHiveScan("nation", test::eq("n_regionkey", 1LL))
          .project({"n_nationkey", "n_name", "1", "n_comment"})
          .build());
}

// Verify that multi-table OR filter with per-table extraction preserves the
// cross-combination filter.
TEST_F(FilterPushdownTest, multiTableOrFilter) {
  constexpr auto kCrossFilter =
      "(n_name = 'FRANCE' AND r_name = 'EUROPE') OR "
      "(n_name = 'JAPAN' AND r_name = 'ASIA')";

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(
          fmt::format(
              "SELECT * "
              "FROM nation, region "
              "WHERE n_regionkey = r_regionkey AND ({})",
              kCrossFilter)),
      matchHiveScan("nation", test::in("n_name", {"FRANCE", "JAPAN"}))
          .hashJoin(
              matchHiveScan("region", test::in("r_name", {"ASIA", "EUROPE"})),
              velox::core::JoinType::kInner,
              {.filter = kCrossFilter})
          // TODO: Eliminate the output-key reconstruction Project.
          .project()
          .build());
}

// Two base-column predicates (a <> 0 and c = 5) are evaluated below the cross
// join, on the Values(t) side.
TEST_F(FilterPushdownTest, belowSingleRowSubqueryCrossJoin) {
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(
          "WITH t AS (SELECT * FROM (VALUES (0, 5), (1, 5), (2, 99)) AS _(a, c)), "
          "     u AS (SELECT * FROM (VALUES (10)) AS _(b)) "
          "SELECT (SELECT max(b) FROM u) / a AS pt "
          "FROM t WHERE a <> 0 AND c = 5 GROUP BY 1 "
          "HAVING (SELECT max(b) FROM u) / a > 1"),
      matchValues(ROW({"a", "c"}, INTEGER()))
          .filter("neq(a, 0) AND eq(c, 5)")
          .nestedLoopJoinInner(
              matchValues().singleAggregation(), "gt(divide(max, a), 1)")
          .project()
          .singleAggregation()
          .build());
}

} // namespace
} // namespace facebook::axiom::optimizer

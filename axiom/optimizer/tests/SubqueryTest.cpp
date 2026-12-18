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

#include <folly/ScopeGuard.h>
#include "axiom/connectors/hive/HiveMetadataConfig.h"
#include "axiom/optimizer/tests/HiveQueriesTestBase.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class SubqueryTest : public test::HiveQueriesTestBase,
                     public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    useV2_ = GetParam();
    test::HiveQueriesTestBase::SetUp();
  }

  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    createTpchTables(
        {velox::tpch::Table::TBL_NATION,
         velox::tpch::Table::TBL_REGION,
         velox::tpch::Table::TBL_CUSTOMER,
         velox::tpch::Table::TBL_ORDERS,
         velox::tpch::Table::TBL_SUPPLIER});
  }
};

TEST_P(SubqueryTest, uncorrelatedScalar) {
  // = <subquery>
  {
    auto query =
        "select * from nation where n_regionkey "
        "= (select r_regionkey from region where r_name like 'AF%')";

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}, "r_name like 'AF%'")
                               .enforceSingleRow(),
                           velox::core::JoinType::kInner)
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // IN <subquery>
  {
    auto query =
        "select * from nation where n_regionkey "
        "IN (select r_regionkey from region where r_name > 'ASIA')";

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", test::gt("r_name", "ASIA")),
                           velox::core::JoinType::kLeftSemiFilter)
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // IN <subquery> with coercion. The subquery returns a tinyint, which needs to
  // be coerced to bigint to match the left side of the IN predicate.
  {
    auto query =
        "select * from nation where n_regionkey "
        "IN (select cast(r_regionkey as tinyint) from region where r_name > 'ASIA')";

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    auto matcher =
        matchHiveScan("nation")
            .hashJoin(
                matchHiveScan("region", test::gt("r_name", "ASIA"))
                    .project({"cast(cast(r_regionkey as tinyint) as bigint)"}),
                velox::core::JoinType::kLeftSemiFilter)
            .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // NOT IN <subquery>
  {
    auto query =
        "select * from nation where n_regionkey "
        "NOT IN (select r_regionkey from region where r_name > 'ASIA')";

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", test::gt("r_name", "ASIA")),
                           velox::core::JoinType::kAnti,
                           {.nullAware = true})
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// IN list mixing subqueries with non-subquery expressions.
TEST_P(SubqueryTest, inListWithMixedSubqueries) {
  // IN list with a scalar subquery and a literal. The scalar subquery is
  // extracted and cross-joined, and the IN reads its result as a column: v2
  // evaluates it as the cross join's condition, v1 as a filter above it.
  {
    auto query =
        "SELECT * FROM nation WHERE n_regionkey IN "
        "((SELECT max(r_regionkey) FROM region), 2)";
    SCOPED_TRACE(query);

    const std::string inPredicate = "\"in\"(n_regionkey, max_key, 2)";
    auto plan = toSingleNodePlan(query);
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoinInner(
                           matchHiveScan("region").singleAggregation(
                               {}, {"max(r_regionkey) as max_key"}),
                           useV2_ ? inPredicate : "")
                       .filterIf(!useV2_, inPredicate)
                       .projectIf(!useV2_)
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // IN list with two scalar subqueries. Both are extracted and the IN reads
  // their results as columns. The two single-row subqueries are joined to
  // each other, and the pair is joined onto the outer input once.
  {
    auto query =
        "SELECT * FROM nation WHERE n_regionkey IN "
        "((SELECT max(r_regionkey) FROM region), "
        " (SELECT min(r_regionkey) FROM region))";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchHiveScan("nation")
            .nestedLoopJoinInner(
                matchHiveScan("region")
                    .singleAggregation({}, {"max(r_regionkey) as max_key"})
                    .nestedLoopJoin(
                        matchHiveScan("region")
                            .aliases({"region_key"})
                            .singleAggregation(
                                {}, {"min(region_key) as min_key"})),
                "\"in\"(n_regionkey, max_key, min_key)")
            .build());
  }
}

TEST_P(SubqueryTest, uncorrelatedInConstantLeftSide) {
  auto query = "SELECT 1 IN (SELECT r_regionkey FROM region)";
  SCOPED_TRACE(query);

  auto matcher = matchHiveScan("region")
                     .filter("r_regionkey IS NULL OR r_regionkey = 1")
                     .hashJoin(
                         matchValues<int64_t>({{1}}),
                         velox::core::JoinType::kRightSemiProject,
                         {.nullAware = true})
                     .project()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);

  // The constant already sits on one task, so the region rows that can match
  // it are gathered there and the join runs on that task.
  auto distributedMatcher =
      matchHiveScan("region")
          .filter("r_regionkey IS NULL OR r_regionkey = 1")
          .partialAggregation({"r_regionkey"}, {})
          .gather()
          .hashJoin(
              matchValues<int64_t>({{1}}),
              velox::core::JoinType::kRightSemiProject,
              {.nullAware = true})
          .project()
          .build();

  auto distributedPlan = planVelox(parseSelect(query));
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(distributedPlan.plan, distributedMatcher);
}

TEST_P(SubqueryTest, correlatedExists) {
  {
    auto query =
        "SELECT * FROM nation WHERE "
        "EXISTS (SELECT * FROM region WHERE r_regionkey = n_regionkey)";

    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kLeftSemiFilter)
                       .build();

    {
      SCOPED_TRACE(query);
      auto plan = toSingleNodePlan(query);
      AXIOM_ASSERT_PLAN(plan, matcher);
    }

    query =
        "SELECT * FROM nation WHERE "
        "EXISTS (SELECT 1 FROM region WHERE r_regionkey = n_regionkey)";

    {
      SCOPED_TRACE(query);
      auto plan = toSingleNodePlan(query);
      AXIOM_ASSERT_PLAN(plan, matcher);
    }

    // EXISTS with DISTINCT. DISTINCT is semantically unnecessary for EXISTS
    // since EXISTS only checks for row existence. The optimizer should drop the
    // DISTINCT and produce the same plan as above.
    query =
        "SELECT * FROM nation WHERE "
        "EXISTS (SELECT DISTINCT r_name FROM region WHERE r_regionkey = n_regionkey)";

    {
      SCOPED_TRACE(query);
      auto plan = toSingleNodePlan(query);
      AXIOM_ASSERT_PLAN(plan, matcher);
    }
  }

  {
    auto query =
        "SELECT * FROM nation WHERE "
        "EXISTS (SELECT 1 FROM region WHERE r_regionkey > n_regionkey)";

    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoinLeftSemiProject(matchHiveScan("region"))
                       .filter()
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query =
        "WITH a AS (SELECT * FROM nation FULL JOIN region ON n_regionkey = r_regionkey) "
        "SELECT * FROM a WHERE EXISTS(SELECT * FROM(VALUES 1, 2, 3) as t(x) WHERE n_regionkey = x) ";

    auto matcher =
        matchHiveScan("nation")
            .hashJoin(matchHiveScan("region"), velox::core::JoinType::kFull)
            .hashJoin(
                matchValues().project(), velox::core::JoinType::kLeftSemiFilter)
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Correlated conjuncts referencing multiple tables.
  {
    auto query =
        "WITH t as (SELECT n_nationkey AS nkey, r_regionkey AS rkey FROM nation, region WHERE n_regionkey = r_regionkey) "
        "SELECT * FROM t WHERE EXISTS (SELECT * FROM nation WHERE n_nationkey = nkey AND n_regionkey = rkey)";

    auto matcher =
        matchHiveScan("nation")
            .hashJoin(matchHiveScan("region"), velox::core::JoinType::kInner)
            .hashJoin(
                matchHiveScan("nation"), velox::core::JoinType::kLeftSemiFilter)
            .project()
            .build();

    {
      SCOPED_TRACE(query);
      auto plan = toSingleNodePlan(query);
      AXIOM_ASSERT_PLAN(plan, matcher);
    }
  }
}
TEST_P(SubqueryTest, uncorrelatedProject) {
  // Uncorrelated scalar subquery in projection.
  {
    auto query =
        "SELECT r_name, "
        "   (SELECT count(*) FROM nation) AS total_nations "
        "FROM region";

    // Uncorrelated subquery is cross-joined.
    auto matcher =
        matchHiveScan("region")
            .nestedLoopJoinInner(
                matchHiveScan("nation").singleAggregation({}, {"count(*)"}))
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Uncorrelated scalar subquery in projection with global aggregation in the
  // outer query.
  {
    auto query =
        "SELECT array_agg(r_name), "
        "   (SELECT count(*) FROM nation) AS total_nations "
        "FROM region";

    // The scalar subquery must be cross-joined AFTER the aggregation.
    auto matcher =
        matchHiveScan("region")
            .singleAggregation({}, {"array_agg(r_name)"})
            .nestedLoopJoinInner(
                matchHiveScan("nation").singleAggregation({}, {"count(*)"}))
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Uncorrelated scalar subquery in projection with GROUP BY aggregation in the
  // outer query.
  {
    auto query =
        "SELECT n_regionkey, array_agg(n_name), "
        "   (SELECT count(*) FROM region) AS total_regions "
        "FROM nation "
        "GROUP BY n_regionkey";

    // The scalar subquery must be cross-joined AFTER the aggregation.
    auto matcher =
        matchHiveScan("nation")
            .singleAggregation({"n_regionkey"}, {"array_agg(n_name)"})
            .nestedLoopJoinInner(
                matchHiveScan("region").singleAggregation({}, {"count(*)"}))
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // IN <subquery> in projection.
  {
    auto query =
        "SELECT n_name, "
        "   n_regionkey IN (SELECT r_regionkey FROM region WHERE r_name > 'ASIA') AS in_region "
        "FROM nation";

    // IN subquery in projection is transformed into a LEFT SEMI PROJECT join
    // with a mark column. nullAware is true for IN semantics.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", test::gt("r_name", "ASIA")),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = true})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // NOT IN <subquery> in projection.
  {
    auto query =
        "SELECT n_name, "
        "   n_regionkey NOT IN (SELECT r_regionkey FROM region WHERE r_name > 'ASIA') AS not_in_region "
        "FROM nation";

    // NOT IN subquery in projection is transformed into a LEFT SEMI PROJECT
    // join with a mark column and NOT applied to the result. nullAware is true.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", test::gt("r_name", "ASIA")),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = true})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Uncorrelated EXISTS in projection.
  {
    auto query =
        "SELECT r_name, "
        "   EXISTS (SELECT 1 FROM nation) AS has_nations "
        "FROM region";

    // One subquery row settles existence, so both optimizers cap the subquery
    // at one row. The projection reading that answer is spelled with a
    // generated name under either, so it stays unasserted.
    auto matcher =
        matchHiveScan("region")
            .nestedLoopJoin(
                matchHiveScan("nation").finalLimit(0, 1).singleAggregationIf(
                    !useV2_),
                useV2_ ? velox::core::JoinType::kLeftSemiProject
                       : velox::core::JoinType::kInner)
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Uncorrelated NOT EXISTS in projection.
  {
    auto query =
        "SELECT r_name, "
        "   NOT EXISTS (SELECT 1 FROM nation) AS no_nations "
        "FROM region";

    // One row of the subquery settles existence, which the limit reads. v1
    // then counts that row; v2 marks each outer row against it.
    auto matcher =
        matchHiveScan("region")
            .nestedLoopJoin(
                matchHiveScan("nation").finalLimit(0, 1).singleAggregationIf(
                    !useV2_),
                useV2_ ? velox::core::JoinType::kLeftSemiProject
                       : velox::core::JoinType::kInner)
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, repeatedUncorrelatedScalar) {
  // References to one uncorrelated scalar subquery from the same scope share a
  // single evaluation. A reference inside another subquery's body evaluates it
  // again: reading the outer's copy would correlate the body.
  auto query =
      "SELECT "
      "  IF(n_regionkey > (SELECT max(r_regionkey) FROM region), "
      "     (SELECT s_suppkey FROM supplier "
      "      WHERE s_suppkey = (SELECT max(r_regionkey) FROM region)), "
      "     -1) AS a, "
      "  (SELECT max(r_regionkey) FROM region) AS b "
      "FROM nation";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchHiveScan("nation")
          .nestedLoopJoin(
              matchHiveScan("region")
                  .aliases({"outer_region_key"})
                  .singleAggregation({}, {"max(outer_region_key) as max_key"})
                  .nestedLoopJoin(
                      matchHiveScan("supplier")
                          .hashJoinInner(
                              matchHiveScan("region")
                                  .aliases({"body_region_key"})
                                  .singleAggregation(
                                      {}, {"max(body_region_key) as body_max"}),
                              {.keys = {{"s_suppkey = body_max"}}})
                          .enforceSingleRow()))
          .project(
              {"if(gt(n_regionkey, max_key), s_suppkey, -1) as a",
               "max_key as b"})
          .build());
}

TEST_P(SubqueryTest, repeatedUncorrelatedScalarInSemiBody) {
  // An IN body and the query around it read the same uncorrelated scalar. A
  // semi Apply passes out only the outer's columns and a mark, so the body
  // cannot read the outer's copy without correlating; each evaluates its own.
  auto query =
      "SELECT n_name FROM nation "
      "WHERE n_name = (SELECT max(r_name) FROM region) "
      "AND n_name IN ("
      "  SELECT n_name FROM nation "
      "  WHERE n_name = (SELECT max(r_name) FROM region))";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchHiveScan("region")
          .aliases({"outer_region_name"})
          .singleAggregation({}, {"max(outer_region_name) as outer_max"})
          .hashJoinInner(
              matchHiveScan("nation")
                  .aliases({"outer_name"})
                  .hashJoinLeftSemiFilter(
                      matchHiveScan("nation")
                          .aliases({"inner_name"})
                          .hashJoinInner(
                              matchHiveScan("region")
                                  .aliases({"inner_region_name"})
                                  .singleAggregation(
                                      {},
                                      {"max(inner_region_name) as inner_max"}),
                              {.keys = {{"inner_name = inner_max"}}}),
                      {.keys = {{"outer_name = inner_max"}}}),
              {.keys = {{"outer_max = outer_name"}}})
          .build());
}

TEST_P(SubqueryTest, repeatedUncorrelatedScalarInUnion) {
  // A repeated uncorrelated scalar is reused within a UNION leg, but evaluated
  // independently from the enclosing query.
  auto query =
      "SELECT n_name FROM nation "
      "WHERE n_name = (SELECT max(r_name) FROM region) "
      "AND n_name IN ("
      "  SELECT n_name FROM nation "
      "  WHERE n_name = (SELECT max(r_name) FROM region) "
      "    AND n_comment <= (SELECT max(r_name) FROM region) "
      "  UNION SELECT r_name FROM region)";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchHiveScan("nation")
          .aliases({"inner_name", "inner_comment"})
          .hashJoinInner(
              matchHiveScan("region")
                  .aliases({"inner_region_name"})
                  .singleAggregation(
                      {}, {"max(inner_region_name) as inner_max"}),
              {.keys = {{"inner_name = inner_max"}},
               .filter = "inner_name >= inner_comment"})
          .localPartition(matchHiveScan("region")
                              .aliases({"union_region_name"})
                              .project({"union_region_name as union_name"}))
          .aliases({"union_name"})
          .hashJoinRightSemiFilter(
              matchHiveScan("nation")
                  .aliases({"outer_name"})
                  .hashJoinInner(
                      matchHiveScan("region")
                          .aliases({"outer_region_name"})
                          .singleAggregation(
                              {}, {"max(outer_region_name) as outer_max"}),
                      {.keys = {{"outer_name = outer_max"}}}),
              {.keys = {{"union_name = outer_name"}}})
          .build());
}

TEST_P(SubqueryTest, uncorrelatedScalarPerUnionBranch) {
  // Two UNION branches read the same uncorrelated scalar subquery, one of
  // them from inside another subquery's body. A branch can only read a value
  // its own input produces, so each branch evaluates the subquery itself.
  auto query =
      "SELECT (SELECT max(r_regionkey) FROM region) AS a FROM nation "
      "UNION ALL "
      "SELECT (SELECT s_suppkey FROM supplier "
      "        WHERE s_suppkey = (SELECT max(r_regionkey) FROM region)) AS a "
      "FROM customer";
  SCOPED_TRACE(query);

  auto matchMax = []() {
    return matchHiveScan("region")
        .aliases({"region_key"})
        .singleAggregation({}, {"max(region_key) as max_key"});
  };

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchHiveScan("nation")
          .nestedLoopJoin(matchMax())
          .project({"max_key as a"})
          .localPartition(matchHiveScan("customer")
                              .nestedLoopJoin(matchHiveScan("supplier")
                                                  .hashJoinInner(matchMax())
                                                  .enforceSingleRow())
                              .project({"s_suppkey as a"}))
          .build());
}

TEST_P(SubqueryTest, correlatedIn) {
  // Find customers with at least one order.
  {
    auto query =
        "SELECT c.c_custkey, c.c_name FROM customer AS c "
        "WHERE c.c_custkey IN ("
        "  SELECT o.o_custkey FROM orders AS o "
        "  WHERE o.o_custkey = c.c_custkey)";

    // Correlated IN subquery creates a semi-join. The optimizer may flip
    // the join order and use RIGHT SEMI.
    auto matcher =
        matchHiveScan("orders")
            .hashJoin(
                matchHiveScan("customer"), core::JoinType::kRightSemiFilter)
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Find customers with no orders.
  {
    auto query =
        "SELECT c.c_custkey, c.c_name FROM customer AS c "
        "WHERE c.c_custkey NOT IN ("
        "  SELECT o.o_custkey FROM orders AS o "
        "  WHERE o.o_custkey = c.c_custkey)";

    // The correlation repeats the IN equality, so membership is existence:
    // the join carries a mark but needs no null-aware key.
    auto matcher = matchHiveScan("orders")
                       .hashJoin(
                           matchHiveScan("customer"),
                           core::JoinType::kRightSemiProject,
                           {.nullAware = false})
                       .filter()
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Correlated IN subquery with non-equality filter in the SELECT list produces
  // a null-aware semi-project join (mark column) with extra filter. The
  // optimizer must not flip this to a right semi-project join because Velox
  // does not support null-aware right semi project join with extra filter.
  {
    // Make t small and u large so the optimizer prefers the right-hash variant.
    testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
        ->setStats(
            100, {{"a", {.numDistinct = 100}}, {"b", {.numDistinct = 100}}});
    testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
        ->setStats(
            10'000,
            {{"x", {.numDistinct = 10'000}}, {"y", {.numDistinct = 10'000}}});

    auto query =
        "SELECT t.a IN ("
        "  SELECT u.x FROM u "
        "  WHERE u.y < t.b"
        ") FROM t";
    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u").hashJoin(
                               matchScan("t"), core::JoinType::kLeftSemiFilter),
                           core::JoinType::kLeftSemiProject,
                           {.nullAware = true})
                       .project()
                       .build();

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

TEST_P(SubqueryTest, correlatedTopNPerOuter) {
  // v1 declines a LIMIT in a correlated scalar subquery.
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  // The body is ranked once, partitioned by the correlation key, and joined
  // back: it is read once rather than once per outer row. The body selects
  // only `x`, so `y` reaching the ranking and the join is the correlation key
  // carried back through the Project that dropped it.
  {
    auto query =
        "SELECT (SELECT u.x FROM u WHERE u.y = t.b ORDER BY u.z LIMIT 1) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .topNRowNumber({"y"}, {"z"}, 1, /*rankColumn=*/false)
            .project()
            .hashJoinRight(matchScan("t"), {.keys = {{"y = b"}}})
            .build());
  }

  // An expression-valued correlation key is materialized before ranking and
  // joining it back to the outer input.
  {
    auto query = "SELECT (SELECT 1 FROM u WHERE abs(u.y) = t.b LIMIT 1) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project({"abs(y) as pk"})
            .rowNumber({"pk"}, 1)
            .project()
            .hashJoinRight(matchScan("t"), {.keys = {{"pk = b"}}})
            .project()
            .build());
  }

  // A grouped INNER LATERAL body applies ORDER BY and LIMIT independently for
  // each outer key, including when the key is absent from SELECT and GROUP BY.
  {
    auto query =
        "SELECT t.a, q.x, q.total FROM t CROSS JOIN LATERAL ("
        "  SELECT u.x, sum(u.z) AS total FROM u WHERE u.y = t.b "
        "  GROUP BY u.x ORDER BY total DESC LIMIT 2"
        ") q";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinInner(
                matchScan("u")
                    .singleAggregation({"y", "x"}, {"sum(z) as total"})
                    .topNRowNumber(
                        {"y"}, {"total DESC"}, 2, /*rankColumn=*/false),
                {.keys = {{"b = y"}}})
            .build());
  }

  // A LIMIT above one row under a scalar bound still has to assert that
  // bound per outer row, so it takes the per-outer form instead.
  {
    auto query = "SELECT (SELECT u.x FROM u WHERE u.y = t.b LIMIT 2) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .assignUniqueId("rn")
            .hashJoinLeft(matchScan("u"), {.keys = {{"b = y"}}})
            .rowNumber({"rn"}, 2)
            .enforceDistinct({"rn"})
            .project()
            .build());
  }
}

TEST_P(SubqueryTest, correlatedExistsOverSemiJoin) {
  // v1 plans this shape differently; the point here is the v2 plan.
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("w", ROW({"p"}, BIGINT()));

  // A correlated EXISTS whose body is itself an existence test plans as
  // nested semi joins, with no per-outer chain above them.
  auto query =
      "SELECT t.a FROM t WHERE EXISTS ("
      "  SELECT 1 FROM u WHERE u.y = t.b AND u.x IN (SELECT w.p FROM w))";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchScan("t")
          .hashJoin(
              matchScan("u").hashJoin(
                  matchScan("w"), core::JoinType::kLeftSemiFilter),
              core::JoinType::kLeftSemiFilter)
          .build());
}

TEST_P(SubqueryTest, correlatedExistsOverLeftJoin) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("w", ROW("p", BIGINT()));

  // The right side cannot affect EXISTS when the predicate above the LEFT JOIN
  // reads only the outer and left inputs.
  auto query =
      "SELECT t.a FROM t WHERE EXISTS ("
      "  SELECT 1 FROM (SELECT u.x, u.y + t.a AS y FROM u) u "
      "  LEFT JOIN w ON u.y = w.p WHERE u.x = t.a)";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(
      plan,
      matchScan("t")
          .assignUniqueId("row_id")
          .hashJoinLeft(
              matchScan("u").project({"x", "true as marker"}),
              {.keys = {{"a = x"}}})
          .project({"a", "row_id", "coalesce(marker, false) as matched"})
          .streamingAggregation(
              {"row_id"}, {"bool_or(matched) as any_match", "arbitrary(a)"})
          .filter("any_match")
          .project({"a"})
          .build());
}

TEST_P(SubqueryTest, correlatedScalarGroupedWithHaving) {
  // v1 declines a correlation predicate over a column outside the GROUP BY.
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  // The body is scanned once.
  {
    auto query =
        "SELECT (SELECT max(u.x) FROM u WHERE u.y = t.b GROUP BY u.z "
        "HAVING count(*) > 1) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .assignUniqueId("rn")
            .hashJoinLeft(
                matchScan("u")
                    .singleAggregation({"y", "z"}, {"max(x)", "count() as cnt"})
                    .filter("cnt > 1")
                    .project({"y", "max"}),
                {.keys = {{"b = y"}}})
            .enforceDistinct({"rn"})
            .project()
            .build());
  }

  // With no join key the body is scanned once per outer row, and an outer
  // whose groups the HAVING all rejects still yields a row.
  {
    auto query =
        "SELECT (SELECT max(u.x) FROM u WHERE u.y > t.b GROUP BY u.z "
        "HAVING count(*) > 1) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project()
            .aliases({std::nullopt, std::nullopt, std::nullopt, "marker"})
            .nestedLoopJoinRight(matchScan("t").assignUniqueId("rn"), "b < y")
            .singleAggregation(
                {"rn", "z"},
                {"max(x) filter (where marker) as m",
                 "count() filter (where marker) as cnt",
                 "arbitrary(marker) as realGroup"})
            .project(
                {"m",
                 "rn",
                 "coalesce(realGroup and cnt > 1, false) as survives"})
            .window(
                {"bool_or(survives) OVER (PARTITION BY rn)",
                 "row_number() OVER (PARTITION BY rn ROWS BETWEEN "
                 "UNBOUNDED PRECEDING AND CURRENT ROW)"})
            .aliases(
                {std::nullopt,
                 std::nullopt,
                 std::nullopt,
                 "any_match",
                 "pad_rn"})
            .filter("survives or (not any_match and pad_rn = 1)")
            .enforceDistinct({"rn"})
            .project()
            .build());
  }

  // A post-aggregation filter reading an outer column is decided per outer
  // row, so the body is scanned once per outer row even with a join key.
  {
    auto query =
        "SELECT (SELECT s.m FROM (SELECT max(u.x) AS m, count(*) AS c "
        "FROM u WHERE u.y = t.b GROUP BY u.z) s WHERE s.c > t.a) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project()
            .aliases({std::nullopt, std::nullopt, std::nullopt, "marker"})
            .hashJoinRight(
                matchScan("t").assignUniqueId("rn"), {.keys = {{"y = b"}}})
            .singleAggregation(
                {"rn", "z"},
                {"max(x) filter (where marker) as m",
                 "count() filter (where marker) as c",
                 "arbitrary(a) as a",
                 "arbitrary(marker) as realGroup"})
            .project(
                {"m", "rn", "coalesce(realGroup and a < c, false) as survives"})
            .window(
                {"bool_or(survives) OVER (PARTITION BY rn)",
                 "row_number() OVER (PARTITION BY rn ROWS BETWEEN "
                 "UNBOUNDED PRECEDING AND CURRENT ROW)"})
            .aliases(
                {std::nullopt,
                 std::nullopt,
                 std::nullopt,
                 "any_match",
                 "pad_rn"})
            .filter("survives or (not any_match and pad_rn = 1)")
            .enforceDistinct({"rn"})
            .project()
            .build());
  }

  // A nondeterministic post-aggregation filter is drawn per outer row, so it
  // takes the same per-outer-row shape even when it reads only the body.
  {
    auto query =
        "SELECT (SELECT s.m FROM (SELECT max(u.x) AS m, count(*) AS c "
        "FROM u WHERE u.y = t.b GROUP BY u.z) s WHERE rand() < 0.5) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project()
            .aliases({std::nullopt, std::nullopt, std::nullopt, "marker"})
            .hashJoinRight(
                matchScan("t").assignUniqueId("rn"), {.keys = {{"y = b"}}})
            .singleAggregation(
                {"rn", "z"},
                {"max(x) filter (where marker) as m",
                 "arbitrary(marker) as realGroup"})
            .project(
                {"m",
                 "rn",
                 "coalesce(realGroup and rand() < 0.5, false) as survives"})
            .window(
                {"bool_or(survives) OVER (PARTITION BY rn)",
                 "row_number() OVER (PARTITION BY rn ROWS BETWEEN "
                 "UNBOUNDED PRECEDING AND CURRENT ROW)"})
            .aliases(
                {std::nullopt,
                 std::nullopt,
                 std::nullopt,
                 "any_match",
                 "pad_rn"})
            .filter("survives or (not any_match and pad_rn = 1)")
            .enforceDistinct({"rn"})
            .project()
            .build());
  }

  // A non-equi correlation with no post-aggregation filter drops no group,
  // so no window collapses the rows.
  {
    auto query =
        "SELECT (SELECT count(*) FROM u WHERE u.y < t.b GROUP BY u.z) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project()
            .aliases({std::nullopt, std::nullopt, "marker"})
            .nestedLoopJoinRight(matchScan("t").assignUniqueId("rn"), "b > y")
            .singleAggregation(
                {"rn", "z"},
                {"count() filter (where marker) as cnt",
                 "arbitrary(marker) as realGroup"})
            .enforceDistinct({"rn"})
            .project({"if(realGroup, cnt, null)"})
            .build());
  }

  // One group per key holds the scalar bound, so nothing asserts it.
  {
    auto query =
        "SELECT (SELECT max(u.x) FROM u WHERE u.y = t.b GROUP BY u.y) FROM t";
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoinLeft(
                matchScan("u").singleAggregation({"y"}, {"max(x)"}),
                {.keys = {{"b = y"}}})
            .build());
  }
}

TEST_P(SubqueryTest, correlatedExistsOverGroupedAggregate) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  // A HAVING on a grouping key filters whole groups, so the body's
  // aggregation is dropped and the HAVING filters the body's rows.
  {
    auto query =
        "SELECT EXISTS (SELECT 1 FROM u WHERE u.y = t.b GROUP BY u.z "
        "HAVING u.z > 0) FROM t";
    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("t")
            .hashJoin(
                matchScan("u").filter("z > 0").project({"y"}),
                velox::core::JoinType::kLeftSemiProject,
                {.keys = {{"b = y"}}})
            .project()
            .build());
  }

  // A nondeterministic HAVING is drawn once per group, so the aggregation stays
  // and the HAVING runs above it.
  {
    auto query =
        "SELECT EXISTS (SELECT 1 FROM u WHERE u.y = t.b GROUP BY u.z "
        "HAVING rand() < 0.5) FROM t";
    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchScan("u")
            .project({"y", "z", "true as matched"})
            .hashJoinRight(
                matchScan("t").assignUniqueId("rn"), {.keys = {{"y = b"}}})
            .singleAggregation({"rn", "z"}, {"arbitrary(matched) as included"})
            .project(
                {"rn", "included", "coalesce(rand() < 0.5, false) as passes"})
            .singleAggregation(
                {"rn"},
                {"bool_or(passes) filter (where included) as anyPasses"})
            .project({"coalesce(anyPasses, false)"})
            .build());
  }
}

// Correlated IN subquery where the correlation predicate is an equality
// on different columns than the IN equality.
TEST_P(SubqueryTest, correlatedInWithCorrelationFilter) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  // Single correlation equality.
  {
    auto query =
        "SELECT t.a IN ("
        "  SELECT u.x FROM u "
        "  WHERE u.y = t.b"
        ") FROM t";

    auto matcher =
        matchScan("t")
            .hashJoin(
                matchScan("u"),
                core::JoinType::kLeftSemiProject,
                {.nullAware = true, .keys = {{"a = x"}}, .filter = "b = y"})
            .project()
            .build();
    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Two correlation equalities.
  {
    auto query =
        "SELECT t.a IN ("
        "  SELECT u.x FROM u "
        "  WHERE u.y = t.b AND u.z = t.c"
        ") FROM t";

    auto matcher = matchScan("t")
                       .hashJoin(
                           matchScan("u"),
                           core::JoinType::kLeftSemiProject,
                           {.nullAware = true,
                            .keys = {{"a = x"}},
                            .filter = "b = y AND c = z"})
                       .project()
                       .build();
    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// Correlated IN subquery with both equality and non-equality correlation
// predicates.
TEST_P(SubqueryTest, correlatedInWithMixedCorrelationFilter) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y", "z"}, BIGINT()));

  auto query =
      "SELECT t.a IN ("
      "  SELECT u.x FROM u "
      "  WHERE u.y = t.b AND u.z < t.c"
      ") FROM t";

  auto matcher = matchScan("t")
                     .hashJoin(
                         matchScan("u"),
                         core::JoinType::kLeftSemiProject,
                         {.nullAware = true,
                          .keys = {{"a = x"}},
                          .filter = "c > z AND b = y"})
                     .project()
                     .build();
  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(SubqueryTest, correlatedInWithCorrelationOnInKey) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  // The correlation holds the subquery to rows equal to the left side, so the
  // IN asks only whether the subquery has a row: no repeated predicate and no
  // null-aware key.
  auto query =
      "SELECT t.a IN ("
      "  SELECT u.x FROM u "
      "  WHERE u.x = t.a"
      ") FROM t";

  auto matcher =
      matchScan("t")
          .hashJoin(
              matchScan("u"),
              core::JoinType::kLeftSemiProject,
              {.nullAware = false, .keys = {{"a = x"}}, .filter = ""})
          .project()
          .build();
  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An IN whose subquery key reads an outer column compares the left side with
// the key in the join condition. In WHERE, where a NULL and a FALSE result both
// drop the row, that is the whole plan.
TEST_P(SubqueryTest, inKeyReadingOuterColumn) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW("x", BIGINT()));

  {
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT a FROM t WHERE a IN (SELECT u.x + t.b FROM u)",
        kTestConnectorId));
    auto matcher =
        matchScan("t")
            .nestedLoopJoinLeftSemiProject(matchScan("u"), "a = b + x")
            .aliases({std::nullopt, "m"})
            .filter("m")
            .project({"a"})
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // A key with rand() is drawn once for each subquery row, even when it reads
  // no subquery column: the comparison is computed once per joined row.
  {
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT a, a IN (SELECT t.b + floor(rand() * 2) FROM u) FROM t",
        kTestConnectorId));
    auto matcher =
        matchScan("t")
            .assignUniqueId("r")
            .nestedLoopJoinLeft(matchScan("u").project({"true AS i"}))
            .project({
                "a",
                "r",
                "if(i, a::double = b::double + floor(rand() * 2.0), false) AS c",
            })
            .project({
                "a",
                "r",
                "coalesce(c, false) AS m",
                "c IS NULL AS n",
            })
            .streamingAggregation(
                {"r"},
                {"bool_or(m) AS any_m", "bool_or(n) AS any_n", "arbitrary(a)"})
            .project({
                "a",
                "CASE WHEN any_m THEN true WHEN any_n THEN null ELSE false END",
            })
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// An IN left side with rand() is computed once per outer row.
TEST_P(SubqueryTest, inNondeterministicLeftSide) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW("b", BOOLEAN()));

  auto plan = toSingleNodePlan(parseSelect(
      "SELECT a FROM t WHERE (rand() < 0.5) IN (SELECT b FROM u)",
      kTestConnectorId));
  auto matcher = matchScan("t")
                     .project({"a", "rand() < 0.5 AS l"})
                     .hashJoin(
                         matchScan("u"),
                         core::JoinType::kLeftSemiFilter,
                         {.keys = {{"l = b"}}})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// IN subquery whose correlation predicate references a sibling of the IN's
// outer table: t and u join into a single source feeding the SEMI on v.
TEST_P(SubqueryTest, correlatedInOnSibling) {
  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW("k", BIGINT()));
  testConnector_->addTable("v", ROW({"k", "b"}, BIGINT()));

  auto query =
      "SELECT * FROM t, u "
      "WHERE t.a IN (SELECT v.b FROM v WHERE v.k = u.k)";

  auto matcher = matchScan("t")
                     .nestedLoopJoinInner(matchScan("u"))
                     .hashJoinLeftSemiFilter(matchScan("v"))
                     .build();
  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// IN subquery where the left-side expression references multiple tables.
TEST_P(SubqueryTest, multiTableInSubquery) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));
  testConnector_->addTable("v", ROW({"e", "f"}, BIGINT()));

  auto query =
      "SELECT * FROM t JOIN u ON t.a = u.c "
      "WHERE ROW(t.b, u.d) IN (SELECT ROW(e, f) FROM v)";

  // The ROW expression over two tables becomes the left key of a semi-join.
  // The inner join is computed first, then the semi-join filters rows.
  auto matcher =
      matchScan("t")
          .hashJoin(matchScan("u"), velox::core::JoinType::kInner)
          .project({"a", "b", "d", "row_constructor(b, d) as key"})
          .hashJoin(
              matchScan("v").project({"row_constructor(e, f) as lookup"}),
              velox::core::JoinType::kLeftSemiFilter,
              {.keys = {{"key = lookup"}}})
          .project({"a", "b", "a", "d"})
          .build();

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

TEST_P(SubqueryTest, correlatedScalar) {
  // Correlated scalar subquery with aggregation in filter.
  {
    auto query =
        "SELECT * FROM region "
        "WHERE r_regionkey = (SELECT min(n_nationkey) FROM nation WHERE n_regionkey = r_regionkey)";

    // The correlated scalar subquery is transformed into a LEFT JOIN with
    // aggregation grouped by the correlation key, then filtered.
    auto matcher = matchHiveScan("region")
                       .hashJoinInner(matchHiveScan("nation")
                                          .singleAggregation(
                                              {"n_regionkey"},
                                              {"min(n_nationkey) as min_key"})
                                          .filter("n_regionkey = min_key"))
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    auto query =
        "SELECT * FROM region "
        "WHERE r_regionkey = (SELECT count(*) FROM nation WHERE n_regionkey = r_regionkey)";

    // The correlated scalar subquery is transformed into a LEFT JOIN with
    // aggregation grouped by the correlation key. The count result is wrapped
    // with COALESCE to return 0 for unmatched rows (instead of NULL from
    // LEFT JOIN).
    auto matcher =
        matchHiveScan("region")
            .hashJoin(
                matchHiveScan("nation")
                    .singleAggregation({"n_regionkey"}, {"count(*) as cnt"})
                    .projectIf(!useV2_),
                velox::core::JoinType::kLeft)
            .filter("r_regionkey = coalesce(cnt, 0)")
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query =
        "SELECT * FROM region "
        "WHERE r_regionkey = (SELECT approx_distinct(n_name) FROM nation WHERE n_regionkey = r_regionkey)";

    auto matcher =
        matchHiveScan("region")
            .hashJoin(
                matchHiveScan("nation")
                    .singleAggregation(
                        {"n_regionkey"},
                        {"approx_distinct(n_name) as distinct_names"})
                    .projectIf(!useV2_),
                velox::core::JoinType::kLeft)
            .filter("r_regionkey = coalesce(distinct_names, 0)")
            .project()
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, correlatedProject) {
  auto matchAggNation = [&]() {
    return matchHiveScan("nation").singleAggregation().projectIf(!useV2_);
  };

  // Correlated scalar subquery in projection with COUNT aggregation.
  {
    auto query =
        "SELECT r_name, "
        "   (SELECT count(*) FROM nation WHERE n_regionkey = r_regionkey) AS cnt "
        "FROM region";

    // The correlated scalar subquery is transformed into a LEFT JOIN with
    // aggregation grouped by the correlation key.
    auto matcher = matchHiveScan("region")
                       .hashJoin(matchAggNation(), velox::core::JoinType::kLeft)
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Correlated scalar subquery in projection with SUM aggregation.
  {
    auto query =
        "SELECT r_name, "
        "(SELECT sum(n_nationkey) FROM nation WHERE n_regionkey = r_regionkey) AS total "
        "FROM region";

    auto matcher = matchHiveScan("region")
                       .hashJoin(matchAggNation(), velox::core::JoinType::kLeft)
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Multiple scalar subqueries in projection.
  {
    auto query =
        "SELECT r_name, "
        "   (SELECT count(*) FROM nation WHERE n_regionkey = r_regionkey) AS cnt, "
        "   (SELECT max(n_nationkey) FROM nation WHERE n_regionkey = r_regionkey) AS max_key "
        "FROM region";

    // Each subquery produces a separate LEFT JOIN.
    auto matcher = matchHiveScan("region")
                       // TODO Optimize to combine the two LEFT JOINs into one.
                       .hashJoinLeft(matchAggNation())
                       .project()
                       .hashJoinLeft(matchAggNation())
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // EXISTS <subquery> in projection.
  {
    auto query =
        "SELECT n_name, "
        "   EXISTS (SELECT 1 FROM region WHERE r_regionkey = n_regionkey) AS has_region "
        "FROM nation";

    // EXISTS subquery in projection is transformed into a LEFT SEMI PROJECT
    // join with a mark column. nullAware is false for EXISTS semantics.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = false})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Correlated IN <subquery> in projection.
  {
    auto query =
        "SELECT n_name, "
        "   n_regionkey IN (SELECT r_regionkey FROM region WHERE r_regionkey = n_regionkey) AS in_region "
        "FROM nation";

    // The correlation repeats the IN equality, so membership is existence and
    // the key is not null-aware, as for the EXISTS above.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = false})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Correlated NOT IN <subquery> in projection.
  {
    auto query =
        "SELECT n_name, "
        "   n_regionkey NOT IN (SELECT r_regionkey FROM region WHERE r_regionkey = n_regionkey) AS not_in_region "
        "FROM nation";

    // Correlated NOT IN subquery in projection is transformed into a LEFT SEMI
    // PROJECT join with a mark column and NOT applied.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = false})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, uncorrelatedExists) {
  // Uncorrelated EXISTS: returns all rows if subquery has rows.
  {
    auto query = "SELECT * FROM region WHERE EXISTS (SELECT 1 FROM nation)";

    // One subquery row settles existence, so the subquery is capped at one
    // row. v1 then counts that row and tests the count below the join; v2
    // marks the outer row and filters on the mark above it, under a name it
    // generates.
    auto matcher =
        matchHiveScan("region")
            .nestedLoopJoin(
                matchHiveScan("nation")
                    .finalLimit(0, 1)
                    .singleAggregationIf(!useV2_, {}, {"count(*) as c"})
                    .filterIf(!useV2_, "not(eq(c, 0))"),
                useV2_ ? velox::core::JoinType::kLeftSemiProject
                       : velox::core::JoinType::kInner)
            .filterIf(useV2_)
            .projectIf(useV2_)
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Uncorrelated NOT EXISTS: returns all rows if subquery has no rows.
  {
    auto query = "SELECT * FROM region WHERE NOT EXISTS (SELECT 1 FROM nation)";

    auto matcher =
        matchHiveScan("region")
            .nestedLoopJoin(
                matchHiveScan("nation")
                    .finalLimit(0, 1)
                    .singleAggregationIf(!useV2_, {}, {"count(*) as c"})
                    .filterIf(!useV2_, "not(not(eq(c, 0)))"),
                useV2_ ? velox::core::JoinType::kLeftSemiProject
                       : velox::core::JoinType::kInner)
            .filterIf(useV2_)
            .projectIf(useV2_)
            .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, correlatedNotExists) {
  // NOT EXISTS with equality correlation in filter.
  {
    auto query =
        "SELECT * FROM nation WHERE "
        "NOT EXISTS (SELECT * FROM region WHERE r_regionkey = n_regionkey)";

    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kAnti,
                           {.nullAware = false})
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // NOT EXISTS with non-equality correlation in filter.
  {
    auto query =
        "SELECT * FROM nation WHERE "
        "NOT EXISTS (SELECT 1 FROM region WHERE r_regionkey > n_regionkey)";

    // NOT EXISTS with non-equality correlation uses nested loop join with
    // LEFT SEMI PROJECT, then filters and negates the result.
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoinLeftSemiProject(matchHiveScan("region"))
                       .filter()
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // NOT EXISTS in projection.
  {
    auto query =
        "SELECT n_name, "
        "   NOT EXISTS (SELECT 1 FROM region WHERE r_regionkey = n_regionkey) AS no_region "
        "FROM nation";

    // NOT EXISTS subquery in projection is transformed into a LEFT SEMI PROJECT
    // join with a mark column and NOT applied.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("region", {}),
                           velox::core::JoinType::kLeftSemiProject,
                           {.nullAware = false})
                       .project()
                       .build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// A conjunct of a correlated subquery that reads only the outer row filters the
// outer rows below a filtering semi join, as does an equality its keys imply.
// NOT EXISTS and a projected EXISTS keep it on the join, where it decides the
// result.
TEST_P(SubqueryTest, outerOnlyConjunct) {
  {
    SCOPED_TRACE("EXISTS");
    auto plan = toSingleNodePlan(
        "SELECT * FROM nation "
        "WHERE EXISTS ("
        "    SELECT 1 FROM region "
        "    WHERE r_regionkey = n_regionkey AND n_nationkey < 10)");
    auto matcher =
        matchHiveScan("nation", test::lt("n_nationkey", int64_t{10}))
            .hashJoinLeftSemiFilter(
                matchHiveScan("region"),
                {.keys = {{"n_regionkey = r_regionkey"}}, .filter = ""})
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("Equality the keys imply");
    auto plan = toSingleNodePlan(
        "SELECT * FROM nation "
        "WHERE EXISTS ("
        "    SELECT 1 FROM region "
        "    WHERE r_regionkey = n_regionkey AND r_regionkey = n_nationkey)");
    auto matcher =
        matchHiveScan("region")
            .hashJoinRightSemiFilter(
                matchHiveScan("nation", {}, "n_nationkey = n_regionkey"),
                {.keys = {{"r_regionkey = n_regionkey"}}, .filter = ""})
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("NOT EXISTS");
    auto plan = toSingleNodePlan(
        "SELECT * FROM nation "
        "WHERE NOT EXISTS ("
        "    SELECT 1 FROM region "
        "    WHERE r_regionkey = n_regionkey AND n_nationkey < 10)");
    auto matcher = matchHiveScan("nation", {})
                       .hashJoinAnti(
                           matchHiveScan("region"),
                           {
                               .nullAware = false,
                               .keys = {{"n_regionkey = r_regionkey"}},
                               .filter = "n_nationkey < 10",
                           })
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("Projected EXISTS");
    auto plan = toSingleNodePlan(
        "SELECT n_name, EXISTS ("
        "    SELECT 1 FROM region "
        "    WHERE r_regionkey = n_regionkey AND n_nationkey < 10) "
        "FROM nation");
    auto matcher = matchHiveScan("nation", {})
                       .hashJoinLeftSemiProject(
                           matchHiveScan("region"),
                           {
                               .nullAware = false,
                               .keys = {{"n_regionkey = r_regionkey"}},
                               .filter = "n_nationkey < 10",
                           })
                       .aliases({std::nullopt, "m"})
                       .project({"n_name", "m"})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(SubqueryTest, unnest) {
  testConnector_->addTable("t", ROW({"a"}, ARRAY(BIGINT())));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  testConnector_->addTable("v", ROW({"n", "m"}, BIGINT()));

  {
    auto query =
        "select * from t, unnest(a) as v(n) where n in (SELECT x FROM u) ";

    auto logicalPlan = parseSelect(query, kTestConnectorId);
    auto matcher = matchScan("t").unnest().hashJoin(matchScan("u")).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query =
        "select * from t, unnest(a) as v(n) where EXISTS (SELECT * FROM u WHERE x = n) ";

    auto logicalPlan = parseSelect(query, kTestConnectorId);
    auto matcher = matchScan("t").unnest().hashJoin(matchScan("u")).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query =
        "select (SELECT sum(y) FROM u WHERE x = n) from t, unnest(a) as v(n)";

    auto logicalPlan = parseSelect(query, kTestConnectorId);
    auto matcher = matchScan("t")
                       .unnest()
                       .hashJoin(
                           matchScan("u").aggregation().projectIf(!useV2_),
                           core::JoinType::kLeft)
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, enforceSingleRow) {
  auto query =
      "SELECT * FROM region "
      "WHERE r_regionkey > (SELECT n_regionkey FROM nation)";
  auto logicalPlan = parseSelect(query);

  {
    auto matcher = matchHiveScan("region")
                       .nestedLoopJoinInner(
                           matchHiveScan("nation").enforceSingleRow(),
                           "r_regionkey > n_regionkey")
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);

    auto planned =
        planVelox(logicalPlan, MultiFragmentPlan::Options::singleNode());
    VELOX_ASSERT_THROW(
        runVelox(*planned.plan), "Expected single row of input.");
  }

  {
    auto matcher = matchHiveScan("region")
                       .nestedLoopJoinInner(
                           matchHiveScan("nation")
                               .gather()
                               .localPartition()
                               .enforceSingleRow()
                               .broadcast(),
                           "r_regionkey > n_regionkey")
                       .gather()
                       .build();

    auto distributedPlan = planVelox(logicalPlan);
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(distributedPlan.plan, matcher);
  }
}

TEST_P(SubqueryTest, enforceSingleRowInProjection) {
  auto query =
      "SELECT (SELECT r_regionkey FROM region WHERE r_name = 'AFRICA') "
      "FROM nation";
  auto logicalPlan = parseSelect(query);

  {
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoin(
                           matchHiveScan("region", test::eq("r_name", "AFRICA"))
                               .enforceSingleRow())
                       .build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    // TODO: Plan has an extra fragment and an extra shuffle. A
    // broadcast-then-EnforceSingleRow shape would collapse the gather
    // + broadcast pair into a single broadcast with EnforceSingleRow
    // running on each consumer.
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoin(
                           matchHiveScan("region", test::eq("r_name", "AFRICA"))
                               .gather()
                               .localPartition()
                               .enforceSingleRow()
                               .broadcast())
                       .gather()
                       .build();

    auto distributedPlan = planVelox(logicalPlan);
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(distributedPlan.plan, matcher);
  }
}

TEST_P(SubqueryTest, uncorrelatedGroupingKey) {
  auto query =
      "SELECT r_name, (SELECT count(*) FROM nation) FROM region GROUP BY 1, 2";
  SCOPED_TRACE(query);

  auto matcher = matchHiveScan("region")
                     .nestedLoopJoin(matchHiveScan("nation").aggregation())
                     .aggregation()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(SubqueryTest, correlatedGroupingKey) {
  auto query =
      "SELECT r_name, (SELECT count(*) FROM nation WHERE n_regionkey = r_regionkey) + 1 "
      "FROM region GROUP BY 1, 2";
  SCOPED_TRACE(query);

  auto matcher =
      matchHiveScan("region")
          .hashJoin(
              matchHiveScan("nation").aggregation().projectIf(!useV2_),
              core::JoinType::kLeft)
          .project()
          .aggregation()
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(SubqueryTest, nonEquiCorrelatedScalar) {
  // Correlated scalar subquery with non-equi correlation condition.
  {
    auto query =
        "SELECT * FROM region "
        "WHERE (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) > 3";
    SCOPED_TRACE(query);

    auto logicalPlan = parseSelect(query);

    {
      auto matcher = matchHiveScan("region")
                         .assignUniqueId("unique_id")
                         .nestedLoopJoinLeft(
                             matchHiveScan("nation").project(
                                 {"n_regionkey", "true as marker"}),
                             "r_regionkey > n_regionkey")
                         .streamingAggregation(
                             {"unique_id"},
                             {
                                 "count(*) filter (where marker) as cnt",
                                 "arbitrary(r_regionkey)",
                                 "arbitrary(r_name)",
                                 "arbitrary(r_comment)",
                             })
                         .filter("cnt > 3")
                         .project()
                         .build();

      auto plan = toSingleNodePlan(logicalPlan);
      AXIOM_ASSERT_PLAN_V2(plan, matcher);
    }

    {
      auto matcher = matchHiveScan("region")
                         .assignUniqueId("unique_id")
                         .nestedLoopJoinLeft(
                             matchHiveScan("nation")
                                 .project({"n_regionkey", "true as marker"})
                                 .broadcast(),
                             "r_regionkey > n_regionkey")
                         .streamingAggregation(
                             {"unique_id"},
                             {
                                 "count(*) filter (where marker) as cnt",
                                 "arbitrary(r_regionkey) as r_regionkey",
                                 "arbitrary(r_name) as r_name",
                                 "arbitrary(r_comment) as r_comment",
                             })
                         .filter("cnt > 3")
                         .project({"r_regionkey", "r_name", "r_comment"})
                         .gather()
                         .build();
      AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planVelox(logicalPlan).plan, matcher);
    }
  }

  // Equi AND non-equi correlation clauses.
  {
    auto query =
        "SELECT r_name FROM region "
        "WHERE (SELECT count(*) FROM nation "
        "         WHERE n_regionkey = r_regionkey "
        "               AND length(n_name) < length(r_name)) > 3";
    SCOPED_TRACE(query);

    auto logicalPlan = parseSelect(query);

    {
      auto matcher = matchHiveScan("region")
                         .assignUniqueId("unique_id")
                         .hashJoin(
                             matchHiveScan("nation").project(
                                 {"true as marker", "n_name", "n_regionkey"}),
                             velox::core::JoinType::kLeft)
                         .streamingAggregation(
                             {"unique_id"},
                             {
                                 "count(*) filter (where marker) as cnt",
                                 "arbitrary(r_regionkey)",
                                 "arbitrary(r_name)",
                             })
                         .filter("cnt > 3")
                         .project()
                         .build();

      auto plan = toSingleNodePlan(logicalPlan);
      AXIOM_ASSERT_PLAN_V1(plan, matcher);
    }
  }
}

// Correlated scalar subquery over a source that contains aggregation (e.g., a
// CTE with GROUP BY). The subquery's own aggregation (COUNT(*)) is stacked on
// top of the inner aggregation, producing two AggregateNode levels. The
// correlation predicates include a non-equi condition (BETWEEN).
TEST_P(SubqueryTest, nonEquiCorrelatedScalarWithNestedAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));

  // The inner derived table (SELECT c, COUNT(*) ...) produces an aggregation.
  // The outer COUNT(*) adds a second aggregation level. The correlation
  // references (t.a = x.c AND x.cnt BETWEEN 1 AND t.a) include both equi and
  // non-equi conditions.
  auto query =
      "SELECT * FROM t "
      "WHERE (SELECT COUNT(*) "
      "       FROM (SELECT c, COUNT(*) AS cnt FROM u GROUP BY c) x "
      "       WHERE t.a = x.c AND x.cnt BETWEEN 1 AND t.a) > 0";

  auto matcher =
      matchScan("t")
          .assignUniqueId("unique_id")
          .hashJoin(
              matchScan("u")
                  .singleAggregation({"c"}, {"count(*) as inner_cnt"})
                  .project({"c", "inner_cnt", "true as marker"}),
              velox::core::JoinType::kLeft)
          .streamingAggregation(
              {"unique_id"},
              {
                  "count(*) filter (where marker) as cnt",
                  "arbitrary(a)",
                  "arbitrary(b)",
              })
          .filter("cnt > 0")
          .project()
          .build();

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

TEST_P(SubqueryTest, nonEquiCorrelatedProject) {
  // Correlated scalar subquery with non-equi correlation condition.
  {
    auto query =
        "SELECT length(r_name), (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) FROM region";
    SCOPED_TRACE(query);

    auto logicalPlan = parseSelect(query);

    {
      auto matcher =
          matchHiveScan("nation")
              .project({"n_regionkey", "true as marker"})
              .nestedLoopJoinRight(
                  matchHiveScan("region").assignUniqueId("unique_id"),
                  "r_regionkey > n_regionkey")
              .singleAggregation(
                  {"unique_id"},
                  {
                      "count(*) filter (where marker) as cnt",
                      "arbitrary(r_name) as r_name",
                  })
              .project({"length(r_name)", "cnt"})
              .build();

      auto plan = toSingleNodePlan(logicalPlan);
      AXIOM_ASSERT_PLAN_V2(plan, matcher);
    }

    {
      auto matcher = matchHiveScan("region")
                         .assignUniqueId("unique_id")
                         .nestedLoopJoinLeft(
                             matchHiveScan("nation")
                                 .project({"n_regionkey", "true as marker"})
                                 .broadcast(),
                             "r_regionkey > n_regionkey")
                         .streamingAggregation(
                             {"unique_id"},
                             {
                                 "count(*) filter (where marker) as cnt",
                                 "arbitrary(r_name) as r_name",
                             })
                         .project({"length(r_name)", "cnt"})
                         .gather()
                         .build();
      AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(planVelox(logicalPlan).plan, matcher);
    }
  }
}

// A row ID's rows stay on the task of the outer row that got the ID through an
// Unnest, so the aggregation by it needs no shuffle. It splits locally where
// the driver placement does not prove the rows of an ID are on one driver. Its
// final step is unique on the ID across tasks, so a later aggregation by the
// same ID needs no shuffle either.
TEST_P(SubqueryTest, unnestRowIdColocation) {
  // v1 fails to plan this query.
  if (!useV2_) {
    return;
  }
  testConnector_->addTable("t", ROW({"k", "a"}, {BIGINT(), ARRAY(BIGINT())}));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));
  const auto logicalPlan = parseSelect(
      "SELECT k, "
      "  EXISTS (SELECT 1 FROM UNNEST(a) AS w(e) WHERE e > 15), "
      "  (SELECT count(*) FROM u WHERE u.c < t.k) "
      "FROM t",
      kTestConnectorId);
  const auto matchMarked = [&]() {
    return matchScan("t")
        .assignUniqueId("row_id")
        .unnest({"k", "row_id"}, {"a"})
        .aliases({std::nullopt, std::nullopt, "e", "present"})
        .project({"k", "row_id", "coalesce(present AND e > 15, false) AS m"});
  };
  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchMarked()
          .streamingAggregation(
              {"row_id"}, {"bool_or(m) as matched", "arbitrary(k) as k"})
          .nestedLoopJoinLeft(
              matchScan("u").project({"c", "true as marker"}), "k > c")
          .streamingAggregation(
              {"row_id"},
              {
                  "count(*) filter (where marker) as cnt",
                  "arbitrary(k) as k",
                  "arbitrary(matched) as matched",
              })
          .project({"k", "matched", "cnt"})
          .build());
  // The count over 'u' groups by the same ID.
  AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
      planVelox(logicalPlan).plan,
      matchMarked()
          .partialAggregation(
              {"row_id"}, {"bool_or(m) as matched", "arbitrary(k) as k"})
          .localPartition({"row_id"})
          .finalAggregation(
              {"row_id"}, {"bool_or(matched) as matched", "arbitrary(k) as k"})
          .nestedLoopJoinLeft(
              matchScan("u").project({"c", "true as marker"}).broadcast(),
              "k > c")
          .streamingAggregation(
              {"row_id"},
              {
                  "count(*) filter (where marker) as cnt",
                  "arbitrary(k) as k",
                  "arbitrary(matched) as matched",
              })
          .project({"k", "matched", "cnt"})
          .gather()
          .build());
}

// Stacked correlated subqueries with non-equi predicates share one row ID: an
// aggregating subquery groups by the ID a subquery below it assigned, and
// carries the earlier results through arbitrary().
TEST_P(SubqueryTest, rowIdReuse) {
  // The first scalar's plan: region tagged with 'unique_id' and the count of
  // nations below each region, grouped by it.
  const auto matchFirstCount = [&]() {
    return matchHiveScan("nation")
        .project({"n_regionkey", "true as marker1"})
        .nestedLoopJoinRight(
            matchHiveScan("region").assignUniqueId("unique_id"),
            "r_regionkey > n_regionkey")
        .singleAggregation(
            {"unique_id"},
            {
                "count(*) filter (where marker1) as x",
                "arbitrary(r_regionkey) as r_regionkey",
            });
  };

  {
    SCOPED_TRACE("Two scalars");
    auto query =
        "SELECT "
        "  (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) AS x, "
        "  (SELECT count(*) FROM supplier WHERE s_suppkey < r_regionkey) AS y "
        "FROM region";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "true as marker2"})
            .nestedLoopJoinRight(matchFirstCount(), "r_regionkey > s_suppkey")
            .singleAggregation(
                {"unique_id"},
                {
                    "count(*) filter (where marker2) as y",
                    "arbitrary(x) as x",
                })
            .project({"x", "y"})
            .build());

    // Distributed, the region rows stay on their tasks, so neither aggregation
    // by the ID shuffles.
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        planVelox(parseSelect(query)).plan,
        matchHiveScan("region")
            .assignUniqueId("unique_id")
            .nestedLoopJoinLeft(
                matchHiveScan("nation")
                    .project({"n_regionkey", "true as marker1"})
                    .broadcast(),
                "r_regionkey > n_regionkey")
            .streamingAggregation(
                {"unique_id"},
                {
                    "count(*) filter (where marker1) as x",
                    "arbitrary(r_regionkey) as r_regionkey",
                })
            .nestedLoopJoinLeft(
                matchHiveScan("supplier")
                    .project({"s_suppkey", "true as marker2"})
                    .broadcast(),
                "r_regionkey > s_suppkey")
            .streamingAggregation(
                {"unique_id"},
                {
                    "count(*) filter (where marker2) as y",
                    "arbitrary(x) as x",
                })
            .project({"x", "y"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("WHERE scalar, then a SELECT scalar");
    auto query =
        "SELECT r_regionkey, "
        "  (SELECT count(*) FROM supplier WHERE s_suppkey < r_regionkey) AS y "
        "FROM region "
        "WHERE (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) > 0";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "true as marker2"})
            .nestedLoopJoinRight(
                matchFirstCount().filter("x > 0").project(
                    {"r_regionkey", "unique_id"}),
                "r_regionkey > s_suppkey")
            .singleAggregation(
                {"unique_id"},
                {
                    "count(*) filter (where marker2) as y",
                    "arbitrary(r_regionkey) as r_regionkey",
                })
            .project({"r_regionkey", "y"})
            .build());
  }

  // v1 fails to plan the shapes below.
  if (!useV2_) {
    return;
  }

  {
    SCOPED_TRACE("Scalar, then IN over an aggregate");
    auto query =
        "SELECT "
        "  (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) AS x, "
        "  r_regionkey IN ("
        "    SELECT max(s_nationkey) "
        "    FROM supplier "
        "    WHERE s_suppkey < r_regionkey"
        "  ) AS y "
        "FROM region";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "s_nationkey", "true as marker2"})
            .nestedLoopJoinRight(matchFirstCount(), "r_regionkey > s_suppkey")
            .singleAggregation(
                {"unique_id"},
                {
                    "max(s_nationkey) filter (where marker2) as m",
                    "arbitrary(r_regionkey) as r_regionkey",
                    "arbitrary(x) as x",
                })
            .project(
                {"x",
                 "if(r_regionkey = m, true, "
                 "if((r_regionkey = m) is null, null, false))"})
            .build());
  }

  {
    SCOPED_TRACE("Scalar, then EXISTS over an aggregate");
    auto query =
        "SELECT "
        "  (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) AS x, "
        "  EXISTS ("
        "    SELECT count(*) "
        "    FROM supplier "
        "    WHERE s_suppkey < r_regionkey "
        "    HAVING count(*) > 2"
        "  ) AS y "
        "FROM region";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "true as marker2"})
            .nestedLoopJoinRight(matchFirstCount(), "r_regionkey > s_suppkey")
            .singleAggregation(
                {"unique_id"},
                {
                    "count(*) filter (where marker2) as c",
                    "arbitrary(x) as x",
                })
            .project({"x", "coalesce(c > 2, false)"})
            .build());
  }

  {
    SCOPED_TRACE("Scalar, then a grouped LEFT JOIN LATERAL");
    auto query =
        "SELECT q.x, l.c "
        "FROM ("
        "  SELECT r_regionkey, "
        "    (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) AS x "
        "  FROM region"
        ") q "
        "LEFT JOIN LATERAL ("
        "  SELECT count(*) AS c "
        "  FROM supplier "
        "  WHERE s_suppkey < q.r_regionkey "
        "  GROUP BY s_nationkey"
        ") l ON true";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "s_nationkey", "true as marker2"})
            .nestedLoopJoinRight(matchFirstCount(), "r_regionkey > s_suppkey")
            .singleAggregation(
                {"unique_id", "s_nationkey"},
                {
                    "count(*) filter (where marker2) as c",
                    "arbitrary(x) as x",
                    "arbitrary(marker2) as real_group",
                })
            .project({"x", "if(real_group, c, null)"})
            .build());
  }

  // A grouped scalar subquery keys its single-row check on a row ID of its
  // own.
  {
    SCOPED_TRACE("Scalar, then a grouped scalar");
    auto query =
        "SELECT "
        "  (SELECT count(*) FROM nation WHERE n_regionkey < r_regionkey) AS x, "
        "  ("
        "    SELECT count(*) "
        "    FROM supplier "
        "    WHERE s_suppkey < r_regionkey "
        "    GROUP BY s_nationkey"
        "  ) AS y "
        "FROM region";
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(query),
        matchHiveScan("supplier")
            .project({"s_suppkey", "s_nationkey", "true as marker2"})
            .nestedLoopJoinRight(
                matchFirstCount()
                    .project({"r_regionkey", "x"})
                    .assignUniqueId("row_id"),
                "r_regionkey > s_suppkey")
            .singleAggregation(
                {"row_id", "s_nationkey"},
                {
                    "count(*) filter (where marker2) as c",
                    "arbitrary(x) as x",
                    "arbitrary(marker2) as real_group",
                })
            .enforceDistinct({"row_id"})
            .project({"x", "if(real_group, c, null)"})
            .build());
  }
}

// Uncorrelated scalar (max) followed by a non-equi correlated scalar
// (count(*)) in the same SELECT.
TEST_P(SubqueryTest, uncorrelatedThenNonEquiCorrelatedScalar) {
  auto query =
      "SELECT "
      "  (SELECT max(s_suppkey) FROM supplier) AS x, "
      "  (SELECT count(*) FROM nation WHERE n_regionkey > r_regionkey) AS y "
      "FROM region";
  SCOPED_TRACE(query);

  auto matcher =
      matchHiveScan("nation")
          .project({"n_regionkey", "true as marker"})
          .nestedLoopJoinRight(
              matchHiveScan("region")
                  .nestedLoopJoin(
                      matchHiveScan("supplier")
                          .singleAggregation({}, {"max(s_suppkey) as max_key"}))
                  .assignUniqueId("unique_id"),
              "r_regionkey < n_regionkey")
          .singleAggregation(
              {"unique_id"},
              {
                  "count(*) filter (where marker) as cnt",
                  "arbitrary(max_key) as max_key",
              })
          .project({"max_key as x", "cnt as y"})
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Non-equi correlated scalar (count(*)) followed by a correlated EXISTS
// in the same SELECT.
TEST_P(SubqueryTest, nonEquiCorrelatedScalarThenCorrelatedExists) {
  auto query =
      "SELECT "
      "  (SELECT count(*) FROM nation WHERE n_regionkey > r_regionkey) AS x, "
      "  EXISTS (SELECT 1 FROM supplier WHERE s_suppkey > r_regionkey) AS y "
      "FROM region";
  SCOPED_TRACE(query);

  auto matcher = matchHiveScan("nation")
                     .project({"n_regionkey", "true as marker"})
                     .nestedLoopJoinRight(
                         matchHiveScan("region").assignUniqueId("unique_id"))
                     .singleAggregation(
                         {"unique_id"},
                         {
                             "count(*) filter (where marker) as cnt",
                             "arbitrary(r_regionkey) as r_regionkey",
                         })
                     .project({"r_regionkey", "cnt"})
                     .nestedLoopJoinLeftSemiProject(matchHiveScan("supplier"))
                     .project()
                     .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Non-equi correlated scalar (count(*)) followed by an uncorrelated
// scalar (max) in the same SELECT.
TEST_P(SubqueryTest, nonEquiCorrelatedThenUncorrelatedScalar) {
  auto query =
      "SELECT "
      "  (SELECT count(*) FROM nation WHERE n_regionkey > r_regionkey) AS x, "
      "  (SELECT max(s_suppkey) FROM supplier) AS y "
      "FROM region";
  SCOPED_TRACE(query);

  auto matcher =
      matchHiveScan("nation")
          .project({"n_regionkey", "true as marker"})
          .nestedLoopJoinRight(
              matchHiveScan("region").assignUniqueId("unique_id"),
              "r_regionkey < n_regionkey")
          .singleAggregation(
              {"unique_id"}, {"count(*) filter (where marker) as cnt"})
          .project({"cnt"})
          .nestedLoopJoin(
              matchHiveScan("supplier")
                  .singleAggregation({}, {"max(s_suppkey) as max_key"}))
          .project({"cnt as x", "max_key as y"})
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Correlated EXISTS combined with an uncorrelated IN in the same SELECT.
TEST_P(SubqueryTest, correlatedExistsThenUncorrelatedIn) {
  auto query =
      "SELECT "
      "  EXISTS (SELECT 1 FROM nation WHERE n_regionkey > r_regionkey) AS x, "
      "  r_regionkey IN (SELECT s_suppkey FROM supplier) AS y "
      "FROM region";
  SCOPED_TRACE(query);

  auto matcher =
      matchHiveScan("supplier")
          .hashJoinRightSemiProject(
              matchHiveScan("region").nestedLoopJoinLeftSemiProject(
                  matchHiveScan("nation"), "r_regionkey < n_regionkey"),
              {.nullAware = true})
          .project()
          .build();

  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// Correlated scalar subqueries without aggregation.
// These require EnforceDistinct to validate single-row semantics.
TEST_P(SubqueryTest, correlatedScalarWithoutAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));

  // Equi-correlation: d = b.
  {
    auto query = "SELECT * FROM t WHERE a > (SELECT c FROM u WHERE d = b)";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .assignUniqueId("unique_id")
                       .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                       .enforceDistinct({"unique_id"})
                       .filter("a > c")
                       .project()
                       .build();

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  {
    auto query = "SELECT a + (SELECT c FROM u WHERE d = b) FROM t";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .assignUniqueId("unique_id")
                       .hashJoin(matchScan("u"), velox::core::JoinType::kLeft)
                       .enforceDistinct({"unique_id"})
                       .project({"a + c"})
                       .build();

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Non-equi correlation: d < b.
  {
    auto query = "SELECT * FROM t WHERE a > (SELECT c + d FROM u WHERE d < b)";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .assignUniqueId("unique_id")
                       .nestedLoopJoinLeft(matchScan("u"), "b > d")
                       .enforceDistinct({"unique_id"})
                       .filter("a > c + d")
                       .project()
                       .build();

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    auto query = "SELECT a + (SELECT c + d FROM u WHERE d < b) FROM t";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .assignUniqueId("unique_id")
                       .nestedLoopJoinLeft(matchScan("u"), "b > d")
                       .enforceDistinct({"unique_id"})
                       .project({"a + (c + d)"})
                       .build();

    auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(SubqueryTest, innerJoinOnSubquery) {
  // Subqueries in inner join ON clauses are processed as cross join + filter,
  // reusing the WHERE clause subquery infrastructure.
  const std::string baseJoin =
      "SELECT * FROM nation n JOIN region r ON r.r_regionkey = n.n_regionkey";

  // Uncorrelated scalar subquery in ON clause.
  {
    auto query = baseJoin +
        " AND n.n_nationkey = (SELECT min(s_nationkey) FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("region")
                       .hashJoin(matchHiveScan("nation").hashJoinInner(
                           matchHiveScan("supplier")
                               .singleAggregation({}, {"min(s_nationkey)"})))
                       .project()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // IN subquery in ON clause.
  {
    auto query =
        baseJoin + " AND n.n_nationkey IN (SELECT s_nationkey FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("supplier")
                       .hashJoinRightSemiFilter(matchHiveScan("nation"))
                       .hashJoinInner(matchHiveScan("region"))
                       .project()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // NOT IN subquery in ON clause.
  {
    auto query = baseJoin +
        " AND n.n_nationkey NOT IN (SELECT s_nationkey FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("region")
            .hashJoinInner(matchHiveScan("supplier")
                               .hashJoinRightSemiProject(
                                   matchHiveScan("nation"), {.nullAware = true})
                               .filter()
                               .project())
            .project()
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // EXISTS subquery in ON clause.
  {
    auto query = baseJoin +
        " AND EXISTS (SELECT 1 FROM supplier s"
        " WHERE s.s_nationkey = n.n_nationkey)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("supplier")
                       .hashJoinRightSemiFilter(matchHiveScan("nation"))
                       .hashJoinInner(matchHiveScan("region"))
                       .project()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // NOT EXISTS subquery in ON clause.
  {
    auto query = baseJoin +
        " AND NOT EXISTS (SELECT 1 FROM supplier s"
        " WHERE s.s_nationkey = n.n_nationkey)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("region")
                       .hashJoinInner(matchHiveScan("supplier")
                                          .hashJoinRightSemiProject(
                                              matchHiveScan("nation"),
                                              {.nullAware = false})
                                          .filter()
                                          .project())
                       .project()
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Correlated scalar
  {
    auto query = baseJoin +
        " AND n.n_nationkey > "
        "(SELECT count(*) FROM supplier s WHERE s.s_nationkey = n.n_nationkey)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("nation")
            .hashJoin(
                matchHiveScan("supplier")
                    .singleAggregation({"s_nationkey"}, {"count(*) as cnt"})
                    .projectIf(!useV2_),
                velox::core::JoinType::kLeft)
            .filter("n_nationkey > coalesce(cnt, 0)")
            .hashJoin(matchHiveScan("region"), velox::core::JoinType::kInner)
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // Uncorrelated scalar subquery referencing both sides of the join.
  {
    auto query = baseJoin +
        " AND n.n_nationkey + r.r_regionkey > "
        "(SELECT min(s_nationkey) FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("nation")
                       .hashJoinInner(matchHiveScan("region"))
                       .project()
                       .nestedLoopJoinInner(
                           matchHiveScan("supplier")
                               .singleAggregation({}, {"min(s_nationkey)"}))
                       .project(
                           {"n_nationkey",
                            "n_name",
                            "n_regionkey",
                            "n_comment",
                            "n_regionkey",
                            "r_name",
                            "r_comment"})
                       .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// A filter above a join tree runs once the joins it reads are done. Each row of
// 't' matches 5,000 rows of 'r', so the joins order the LEFT join with the
// count first, and the comparison runs before the join with 'r'.
TEST_P(SubqueryTest, filterAboveJoins) {
  testConnector_->addTable("t", ROW({"k", "rk"}, BIGINT()))
      ->setStats(
          1'000, {{"k", {.numDistinct = 1'000}}, {"rk", {.numDistinct = 10}}});
  testConnector_->addTable("r", ROW({"rk", "name"}, BIGINT()))
      ->setStats(
          50'000,
          {{"rk", {.numDistinct = 10}}, {"name", {.numDistinct = 50'000}}});
  testConnector_->addTable("s", ROW("k", BIGINT()))
      ->setStats(10'000, {{"k", {.numDistinct = 1'000}}});

  const auto matcher = [&]() {
    return matchScan("r")
        .hashJoin(
            matchScan("t")
                .hashJoin(
                    matchScan("s").aliases({"sk"}).singleAggregation(
                        {"sk"}, {"count(*) as cnt"}),
                    velox::core::JoinType::kLeft)
                .filter("k > coalesce(cnt, 0)"),
            velox::core::JoinType::kInner)
        .project({"k", "name"})
        .build();
  };

  {
    SCOPED_TRACE("ON");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(parseSelect(
            "SELECT t.k, r.name "
            "FROM t "
            "JOIN r ON r.rk = t.rk "
            "  AND t.k > (SELECT count(*) FROM s WHERE s.k = t.k)",
            kTestConnectorId)),
        matcher());
  }

  {
    SCOPED_TRACE("WHERE");
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(parseSelect(
            "SELECT t.k, r.name "
            "FROM t "
            "JOIN r ON r.rk = t.rk "
            "WHERE t.k > (SELECT count(*) FROM s WHERE s.k = t.k)",
            kTestConnectorId)),
        matcher());
  }
}

TEST_P(SubqueryTest, leftJoinOnSubquery) {
  // Subqueries in LEFT JOIN ON clauses are supported when they reference only
  // the right (null-supplying) side. See Subqueries.md.
  const std::string baseJoin =
      "SELECT * FROM nation n LEFT JOIN region r ON r.r_regionkey = n.n_regionkey";

  // Uncorrelated IN subquery in LEFT JOIN ON clause.
  {
    auto query = baseJoin + " AND r.r_name IN (SELECT s_name FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("supplier")
                               .hashJoin(
                                   matchHiveScan("region"),
                                   core::JoinType::kRightSemiFilter),
                           core::JoinType::kLeft)
                       .build();

    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Uncorrelated scalar subquery in LEFT JOIN ON clause.
  {
    auto query = baseJoin +
        " AND r.r_regionkey > (SELECT min(s_nationkey) FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("nation")
            .hashJoinLeft(matchHiveScan("region").nestedLoopJoinInner(
                matchHiveScan("supplier")
                    .singleAggregation({}, {"min(s_nationkey) as m"}),
                "r_regionkey > m"))
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // NOT IN subquery in LEFT JOIN ON clause.
  {
    auto query =
        baseJoin + " AND r.r_name NOT IN (SELECT s_name FROM supplier)";
    SCOPED_TRACE(query);

    // The optimizer uses RIGHT SEMI PROJECT with null-aware mark column,
    // then filters NOT(mark) to keep non-matching rows.
    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("supplier")
                               .hashJoin(
                                   matchHiveScan("region"),
                                   core::JoinType::kRightSemiProject,
                                   {.nullAware = true})
                               .filter()
                               .project(),
                           core::JoinType::kLeft)
                       .build();

    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // All conjuncts contain subqueries (no non-subquery condition remains).
  {
    auto query =
        "SELECT * FROM nation n LEFT JOIN region r "
        "ON r.r_name IN (SELECT s_name FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("nation")
            .nestedLoopJoinLeft(matchHiveScan("supplier")
                                    .hashJoin(
                                        matchHiveScan("region"),
                                        core::JoinType::kRightSemiFilter))
            .build();

    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Correlated EXISTS referencing the right (null-supplying) side.
  {
    auto query = baseJoin +
        " AND EXISTS (SELECT 1 FROM supplier s"
        " WHERE s.s_nationkey = r.r_regionkey)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("supplier")
                               .hashJoin(
                                   matchHiveScan("region"),
                                   core::JoinType::kRightSemiFilter),
                           core::JoinType::kLeft)
                       .build();

    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Correlated NOT EXISTS referencing the right (null-supplying) side.
  {
    auto query = baseJoin +
        " AND NOT EXISTS (SELECT 1 FROM supplier s"
        " WHERE s.s_nationkey = r.r_regionkey)";
    SCOPED_TRACE(query);

    auto matcher = matchHiveScan("nation")
                       .hashJoin(
                           matchHiveScan("supplier")
                               .hashJoin(
                                   matchHiveScan("region"),
                                   core::JoinType::kRightSemiProject,
                                   {.nullAware = false})
                               .filter()
                               .project(),
                           core::JoinType::kLeft)
                       .build();

    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Correlated scalar subquery referencing the right (null-supplying) side.
  {
    auto query = baseJoin +
        " AND r.r_regionkey > "
        "(SELECT count(*) FROM supplier s WHERE s.s_nationkey = r.r_regionkey)";
    SCOPED_TRACE(query);

    // The correlated subquery is decorrelated: supplier is semi-joined with
    // a fresh region scan, then aggregated and LEFT JOINed with the outer
    // region scan.
    auto matcher =
        matchHiveScan("nation")
            .hashJoin(
                matchHiveScan("region")
                    .hashJoin(
                        matchHiveScan("supplier")
                            .hashJoin(
                                matchHiveScan("region"),
                                core::JoinType::kLeftSemiFilter)
                            .singleAggregation({"s_nationkey"}, {"count(*)"})
                            .projectIf(!useV2_),
                        core::JoinType::kLeft)
                    .filter()
                    .project(),
                core::JoinType::kLeft)
            .build();

    AXIOM_ASSERT_PLAN_V1(toSingleNodePlan(query), matcher);
  }
}

// Non-equi LEFT JOIN where the left side contains a scalar subquery. The
// scalar subquery cross-join adds an extra table to the left side's DT.
TEST_P(SubqueryTest, nonEquiLeftJoinWithScalarSubquery) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));
  testConnector_->addTable("u", ROW({"c", "d"}, {BIGINT(), BIGINT()}));
  testConnector_->addTable("v", ROW({"e"}, {BIGINT()}));

  auto query =
      "WITH base AS ("
      "  SELECT a, b, (SELECT e FROM v) x FROM t"
      ") "
      "SELECT base.*, u.d "
      "FROM base LEFT JOIN u ON u.c > base.b";
  SCOPED_TRACE(query);

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));

  // The scalar subquery is cross-joined, and the non-equi LEFT JOIN uses a
  // nested-loop join.
  auto matcher = matchScan("t")
                     .nestedLoopJoin(matchScan("v").enforceSingleRow())
                     .nestedLoopJoinLeft(matchScan("u"), "b < c")
                     .project()
                     .build();

  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// LEFT JOIN with a post-join WHERE equality referencing both sides, where one
// operand is not default-null propagating.
TEST_P(SubqueryTest, leftJoinFilterWithNonDefaultNullEquality) {
  auto query =
      "SELECT a.x FROM (VALUES 1) a(x) "
      "LEFT JOIN (VALUES 1) b(y) ON a.x = b.y "
      "WHERE b.y = TRY(a.x)";
  SCOPED_TRACE(query);

  // The constant inputs fold the join and its post-join filter.
  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(plan, matchValues<int32_t>({"x"}, {{1}}).build());
}

TEST_P(SubqueryTest, rightJoinOnSubquery) {
  // RIGHT JOIN is normalized to LEFT JOIN. Subqueries referencing the
  // null-supplying side (left in SQL, right after normalization) are supported.
  // A final Project reorders columns to match the original SQL column order.
  const std::string baseJoin =
      "SELECT * FROM region r RIGHT JOIN nation n ON r.r_regionkey = n.n_regionkey";

  // IN subquery on the null-supplying side.
  {
    auto query = baseJoin + " AND r.r_name IN (SELECT s_name FROM supplier)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("nation")
            .hashJoinLeft(matchHiveScan("supplier")
                              .hashJoinRightSemiFilter(matchHiveScan("region")))
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // Correlated EXISTS referencing the null-supplying side.
  {
    auto query = baseJoin +
        " AND EXISTS (SELECT 1 FROM supplier s"
        " WHERE s.s_nationkey = r.r_regionkey)";
    SCOPED_TRACE(query);

    auto matcher =
        matchHiveScan("nation")
            .hashJoinLeft(matchHiveScan("supplier")
                              .hashJoinRightSemiFilter(matchHiveScan("region")))
            .build();

    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

TEST_P(SubqueryTest, subqueryInOuterJoinOn) {
  if (!useV2_) {
    return;
  }

  // Left-side subquery in LEFT JOIN ON clause.
  {
    auto query =
        "SELECT * FROM nation n LEFT JOIN region r "
        "ON r.r_regionkey = n.n_regionkey "
        "AND n.n_regionkey > (SELECT min(s_nationkey) FROM supplier)";
    SCOPED_TRACE(query);

    // The uncorrelated aggregate joins the preserved side first, so the ON
    // condition reads it as an ordinary column.
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoin(matchHiveScan("supplier").aggregation())
                       .hashJoinLeft(
                           matchHiveScan("region"),
                           {.keys = {{"n_regionkey = r_regionkey"}},
                            .filter = "n_regionkey > min"})
                       .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Right-side (preserved) subquery in RIGHT JOIN ON clause.
  {
    auto query =
        "SELECT * FROM region r RIGHT JOIN nation n "
        "ON r.r_regionkey = n.n_regionkey "
        "AND n.n_regionkey > (SELECT min(s_nationkey) FROM supplier)";
    SCOPED_TRACE(query);

    // RIGHT JOIN becomes a LEFT JOIN with the sides swapped, and the
    // subquery still joins the input whose column the ON condition reads.
    auto matcher = matchHiveScan("nation")
                       .nestedLoopJoin(matchHiveScan("supplier").aggregation())
                       .hashJoinLeft(
                           matchHiveScan("region"),
                           {.keys = {{"n_regionkey = r_regionkey"}},
                            .filter = "n_regionkey > min"})
                       .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  // Subquery in FULL JOIN ON clause.
  {
    auto query =
        "SELECT * FROM nation n FULL JOIN region r "
        "ON r.r_regionkey = n.n_regionkey "
        "AND r.r_name IN (SELECT s_name FROM supplier)";
    SCOPED_TRACE(query);

    // The mark reads only the null-supplying side, so it is computed
    // there and the FULL join's ON condition consumes it.
    auto matcher =
        matchHiveScan("nation")
            .hashJoinFull(
                matchHiveScan("supplier")
                    .hashJoinRightSemiProject(
                        matchHiveScan("region"),
                        {.nullAware = false, .keys = {{"s_name = r_name"}}}),
                {.keys = {{"n_regionkey = r_regionkey"}}})
            .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }
}

TEST_P(SubqueryTest, inSubqueryInsideAggregate) {
  auto matchJoin = [&]() {
    return matchHiveScan("nation").hashJoin(
        matchHiveScan("region"),
        core::JoinType::kLeftSemiProject,
        {.nullAware = true});
  };

  // IN <subquery> inside an aggregate expression.
  {
    auto query =
        "SELECT SUM(CASE WHEN n_regionkey IN "
        "(SELECT r_regionkey FROM region) THEN 1 ELSE 0 END) FROM nation";

    auto matcher = matchJoin().project().singleAggregation().build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // IN <subquery> inside an aggregate FILTER clause.
  {
    auto query =
        "SELECT COUNT(*) FILTER (WHERE n_regionkey IN "
        "(SELECT r_regionkey FROM region)) FROM nation";

    auto matcher = matchJoin().singleAggregation().build();

    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(SubqueryTest, nestedInSubqueries) {
  // IN subquery on a column derived from another IN subquery. The inner IN
  // produces a mark column used to compute 'flag'. The outer IN uses 'flag'
  // as its left key. The optimizer wraps the inner semi-join in a child DT
  // so the outer semi-join references the child DT, not the current DT.
  auto query =
      "SELECT IF(flag IN (SELECT r_regionkey FROM region), 'y', 'n') "
      "FROM ("
      " SELECT IF(n_regionkey IN (SELECT r_regionkey FROM region), 1, 0) AS flag "
      " FROM nation"
      ") t";

  auto inner = matchHiveScan("nation").hashJoin(
      matchHiveScan("region"),
      velox::core::JoinType::kLeftSemiProject,
      {.nullAware = true});
  auto matcher = inner.project()
                     .hashJoin(
                         matchHiveScan("region"),
                         velox::core::JoinType::kLeftSemiProject,
                         {.nullAware = true})
                     .project()
                     .build();

  SCOPED_TRACE(query);
  auto plan = toSingleNodePlan(query);
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// An EXISTS whose body is one row without columns is its condition. In WHERE it
// filters the outer rows, and an equality across two tables becomes a join key.
// NOT EXISTS, a projected EXISTS and an EXISTS under OR read the condition with
// NULL as false; the mark is a column, so a nondeterministic condition is
// evaluated once per row for all its readers. A projected IN whose subquery
// selects an expression of the outer row keeps its join.
TEST_P(SubqueryTest, existsWithNoFromClause) {
  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW("x", BIGINT()));

  {
    SCOPED_TRACE("Equality across tables");
    auto plan = toSingleNodePlan(parseSelect(
        "WITH matched AS ("
        "    SELECT t.a FROM t, u"
        "    WHERE EXISTS (SELECT 1 WHERE t.a = u.x)"
        ") "
        "SELECT (SELECT count(*) FROM matched) FROM t",
        kTestConnectorId));
    auto matcher = matchScan("t")
                       .nestedLoopJoinInner(
                           matchScan("t")
                               .aliases({"a"})
                               .hashJoin(
                                   matchScan("u"),
                                   core::JoinType::kInner,
                                   {.keys = {{"a = x"}}, .filter = ""})
                               .singleAggregation({}, {"count(*) as c"}),
                           "")
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("NOT EXISTS");
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT t.a FROM t, u WHERE NOT EXISTS (SELECT 1 WHERE t.a = u.x)",
        kTestConnectorId));
    auto matcher = matchScan("t")
                       .nestedLoopJoinInner(matchScan("u"), "")
                       .filter("NOT coalesce(a = x, false)")
                       .project({"a"})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("Projected");
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT t.a, EXISTS (SELECT 1 WHERE t.a = u.x) FROM t, u",
        kTestConnectorId));
    auto matcher = matchScan("t")
                       .nestedLoopJoinInner(matchScan("u"), "")
                       .project({"a", "coalesce(a = x, false)"})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("Nondeterministic, read several times");
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT a, e, NOT e "
        "FROM ("
        "    SELECT a, EXISTS (SELECT 1 WHERE a >= 0 AND rand() < 0.5) AS e "
        "    FROM t) "
        "WHERE e OR a = 0",
        kTestConnectorId));
    auto matcher =
        matchScan("t")
            .project({"a", "coalesce(a >= 0 AND rand() < 0.5, false) AS e"})
            .filter("e OR a = 0")
            .project({"a", "e", "NOT e"})
            .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  {
    SCOPED_TRACE("IN, key reading the outer row");
    auto plan = toSingleNodePlan(parseSelect(
        "SELECT a, nullif(a, 1) IN (SELECT x) FROM t, u", kTestConnectorId));
    auto matcher = matchScan("t")
                       .nestedLoopJoinInner(matchScan("u"), "")
                       .project({"a", "x = nullif(a, 1)"})
                       .build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// EXISTS and NOT EXISTS with LIMIT 0 should fold to Boolean Values because the
// subquery produces zero rows.
TEST_P(SubqueryTest, existsWithLimitZero) {
  const std::vector<std::pair<std::string, bool>> queries = {
      {"SELECT EXISTS (SELECT 1 LIMIT 0)", false},
      {"SELECT NOT EXISTS (SELECT 1 LIMIT 0)", true},
  };
  for (const auto& [query, expected] : queries) {
    SCOPED_TRACE(query);
    auto plan = toSingleNodePlan(query);
    auto matcher = matchValues<bool>({{expected}}).build();
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
}

// IN subquery in a projection combined with a correlated NOT EXISTS in the
// WHERE clause. The IN subquery creates a semi-join inside the join input,
// which triggers DT wrapping (excludeOuterJoins). The NOT EXISTS subquery
// must still be processed correctly.
TEST_P(SubqueryTest, inSubqueryWithCorrelatedNotExists) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW("x", BIGINT()));
  testConnector_->addTable("v", ROW("y", BIGINT()));

  auto query =
      "SELECT t.a, sub.flag "
      "FROM t "
      "JOIN ("
      "    SELECT u.x, u.x IN (SELECT y FROM v) AS flag FROM u"
      ") sub ON t.a = sub.x "
      "WHERE NOT EXISTS (SELECT 1 FROM v WHERE v.y = t.a)";

  auto matcher =
      matchScan("u")
          .hashJoinLeftSemiProject(matchScan("v"), {.nullAware = true})
          .hashJoinInner(matchScan("t"))
          .hashJoinAnti(matchScan("v"), {.nullAware = false})
          .project()
          .build();

  auto plan = toSingleNodePlan(parseSelect(query, kTestConnectorId));
  AXIOM_ASSERT_PLAN_V2(plan, matcher);
}

// A distributed IN / NOT IN brings to each probe row every build row its
// three-valued result depends on. Without a correlation, or with one that
// reads only the probe row, both sides are partitioned on the IN key and the
// build's NULL keys and one arbitrary row reach every worker. Otherwise both
// sides are partitioned on the correlation's equalities, or the build is
// broadcast when it has none.
TEST_P(SubqueryTest, nullAwareDistribution) {
  // Cap the broadcast size limit low so a build is broadcast only when no
  // partitioning is correct.
  optimizerOptions_.broadcastSizeLimit = 1024;

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(
          10'000'000,
          {{"a", {.numDistinct = 10'000'000}},
           {"b", {.numDistinct = 10'000'000}}});
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()))
      ->setStats(
          1'000'000,
          {{"c", {.numDistinct = 1'000'000}},
           {"d", {.numDistinct = 1'000'000}}});

  // How a case distributes the join's inputs.
  struct Distribution {
    // Partition keys of t and u, or none when u is broadcast.
    std::vector<std::string> tKeys;
    std::vector<std::string> uKeys;
    // Which side replicates its NULL keys and one arbitrary row.
    bool tReplicatesNulls{false};
    bool uReplicatesNulls{false};
    // Projection of t that computes the filter's expression key, and the join
    // filter, which reads the key.
    std::vector<std::string> tProjection;
    std::optional<std::string> filter;
  };

  struct Case {
    std::string query;
    velox::core::JoinType joinType;
    velox::core::HashJoinDetails join;
    Distribution distribution;
    // Output columns of a projected IN; empty for IN / NOT IN in WHERE.
    std::vector<std::string> projection;
    // Whether the case runs under syntactic join order too.
    bool correlated{false};
    // Whether the join filter is nondeterministic, which keeps the existence
    // side's duplicate rows.
    bool nondeterministic{false};
  };

  const auto matcher =
      [&](const Case& testCase, bool distributed, bool syntacticJoinOrder) {
        const auto& distribution = testCase.distribution;
        const bool broadcast = distribution.uKeys.empty();
        // The v2 optimizer drops the existence side's duplicate rows before
        // its exchange. A right semi join tests t for a match, the others u.
        const bool partialAggregation =
            distributed && useV2_ && !testCase.nondeterministic;
        const bool testsT =
            testCase.joinType == velox::core::JoinType::kRightSemiProject;
        auto build = matchScan("u");
        if (partialAggregation && !testsT) {
          build.partialAggregation();
        }
        build
            .shuffleIf(
                distributed && !broadcast,
                distribution.uKeys,
                distribution.uReplicatesNulls)
            .broadcastIf(distributed && broadcast);
        auto join = testCase.join;
        auto builder = matchScan("t");
        // Join planning computes the key below the join. Syntactic join order
        // computes it for the shuffle only.
        if (!distribution.tProjection.empty() &&
            (distributed || !syntacticJoinOrder)) {
          builder.project(distribution.tProjection);
          join.filter = distribution.filter;
        }
        if (partialAggregation && testsT) {
          builder.partialAggregation();
        }
        builder
            .shuffleIf(
                distributed && !broadcast,
                distribution.tKeys,
                distribution.tReplicatesNulls)
            .hashJoin(std::move(build), testCase.joinType, join);
        if (!testCase.projection.empty()) {
          builder.aliases({std::nullopt, "m"}).project(testCase.projection);
        }
        return builder.gatherIf(distributed).build();
      };

  const Distribution onInKey{
      .tKeys = {"a"}, .uKeys = {"c"}, .uReplicatesNulls = true};
  const Distribution onCorrelation{.tKeys = {"a"}, .uKeys = {"c"}};
  const Distribution broadcastU;

  const std::vector<Case> cases = {
      // Without a correlation, both sides are partitioned on the IN key.
      {
          .query = "SELECT * FROM t WHERE a NOT IN (SELECT c FROM u)",
          .joinType = velox::core::JoinType::kAnti,
          .join = {.nullAware = true, .keys = {{"a = c"}}},
          .distribution = onInKey,
      },
      {
          .query = "SELECT a, a IN (SELECT c FROM u) AS flag FROM t",
          .joinType = velox::core::JoinType::kLeftSemiProject,
          .join = {.nullAware = true, .keys = {{"a = c"}}},
          .distribution = onInKey,
          .projection = {"a", "m"},
      },
      // u probes and t builds, so t replicates its NULL keys.
      {
          .query = "SELECT c, c IN (SELECT a FROM t) AS flag FROM u",
          .joinType = velox::core::JoinType::kRightSemiProject,
          .join = {.nullAware = true, .keys = {{"a = c"}}},
          .distribution =
              {.tKeys = {"a"}, .uKeys = {"c"}, .tReplicatesNulls = true},
          .projection = {"c", "m"},
      },
      // A NULL left side gives NULL when any build row passes the correlation
      // filter, so each probe row must see every build row that can pass it.
      // An equality correlation partitions both sides on the correlated
      // columns.
      {
          .query =
              "SELECT * FROM t WHERE b NOT IN (SELECT d FROM u WHERE u.c = t.a)",
          .joinType = velox::core::JoinType::kAnti,
          .join = {.nullAware = true, .keys = {{"b = d"}}, .filter = "a = c"},
          .distribution = onCorrelation,
          .correlated = true,
      },
      {
          .query =
              "SELECT a, b IN (SELECT d FROM u WHERE u.c = t.a) AS flag FROM t",
          .joinType = velox::core::JoinType::kLeftSemiProject,
          .join = {.nullAware = true, .keys = {{"b = d"}}, .filter = "a = c"},
          .distribution = onCorrelation,
          .projection = {"a", "m"},
          .correlated = true,
      },
      {
          .query =
              "SELECT a, b IN (SELECT d FROM u WHERE u.c = t.a + 1) AS flag "
              "FROM t",
          .joinType = velox::core::JoinType::kLeftSemiProject,
          .join =
              {.nullAware = true, .keys = {{"b = d"}}, .filter = "c = a + 1"},
          .distribution =
              {.tKeys = {"p"},
               .uKeys = {"c"},
               .tProjection = {"a", "b", "a + 1 AS p"},
               .filter = "c = p"},
          .projection = {"a", "m"},
          .correlated = true,
      },
      // A deterministic filter that reads only the probe row accepts every
      // build row or none, so partitioning on the IN key stays correct.
      {
          .query =
              "SELECT a, b IN (SELECT d FROM u WHERE t.a > 0) AS flag FROM t",
          .joinType = velox::core::JoinType::kLeftSemiProject,
          .join = {.nullAware = true, .keys = {{"b = d"}}, .filter = "a > 0"},
          .distribution =
              {.tKeys = {"b"}, .uKeys = {"d"}, .uReplicatesNulls = true},
          .projection = {"a", "m"},
          .correlated = true,
      },
      // A nondeterministic filter is evaluated per row pair, and without an
      // equality correlation no partitioning keeps the rows it accepts
      // together, so the build is broadcast whatever its size.
      {
          .query =
              "SELECT a, b IN (SELECT d FROM u WHERE t.a > rand()) AS flag "
              "FROM t",
          .joinType = velox::core::JoinType::kLeftSemiProject,
          .join =
              {.nullAware = true,
               .keys = {{"b = d"}},
               .filter = "cast(a as double) > rand()"},
          .distribution = broadcastU,
          .projection = {"a", "m"},
          .correlated = true,
          .nondeterministic = true,
      },
      {
          .query =
              "SELECT * FROM t WHERE b NOT IN (SELECT d FROM u WHERE u.c > t.a)",
          .joinType = velox::core::JoinType::kAnti,
          .join = {.nullAware = true, .keys = {{"b = d"}}, .filter = "a < c"},
          .distribution = broadcastU,
          .correlated = true,
      },
  };

  for (const auto& testCase : cases) {
    for (const bool syntacticJoinOrder : {false, true}) {
      if (syntacticJoinOrder && !testCase.correlated) {
        continue;
      }
      SCOPED_TRACE(
          fmt::format(
              "{} (syntacticJoinOrder: {})",
              testCase.query,
              syntacticJoinOrder));
      optimizerOptions_.syntacticJoinOrder = syntacticJoinOrder;
      auto logicalPlan = parseSelect(testCase.query, kTestConnectorId);

      AXIOM_ASSERT_PLAN_V2(
          toSingleNodePlan(logicalPlan),
          matcher(testCase, false, syntacticJoinOrder));
      if (testCase.correlated) {
        AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
            planVelox(logicalPlan).plan,
            matcher(testCase, true, syntacticJoinOrder));
      } else {
        AXIOM_ASSERT_DISTRIBUTED_PLAN(
            planVelox(logicalPlan).plan,
            matcher(testCase, true, syntacticJoinOrder));
      }
    }
  }
}

TEST_P(SubqueryTest, constantFoldingWithoutExecutor) {
  executor_.reset();
  auto logicalPlan =
      parseSelect("SELECT * FROM nation WHERE n_regionkey > (SELECT 1)");

  // `(SELECT 1)` folds to its literal, so the constant reaches the scan as a
  // filter and planning completes with a null executor.
  {
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(
        plan,
        matchHiveScan("nation", test::gt("n_regionkey", int64_t{1})).build());
  }

  {
    auto plan = planVelox(
        logicalPlan, {.maxRemotePartitions = 4, .maxLocalPartitions = 4});
    AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(
        plan.plan,
        matchHiveScan("nation", test::gt("n_regionkey", int64_t{1}))
            .gather()
            .build());
  }
}

AXIOM_INSTANTIATE_V1_V2(SubqueryTest);

} // namespace
} // namespace facebook::axiom::optimizer

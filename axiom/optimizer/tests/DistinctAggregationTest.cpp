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
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class DistinctAggregationTest : public test::QueryTestBase {
 public:
  DistinctAggregationTest() {
    runnerOptions_.maxRemotePartitions = 4;
    runnerOptions_.maxLocalPartitions = 4;
  }

 protected:
  MultiFragmentPlan::Options runnerOptions_;
  OptimizerOptions optimizerOptions_;
};

// Verifies that when all aggregates are DISTINCT with the same key set (the
// grouping keys with each aggregate's column arguments) and no filters, and the
// groups are too few to occupy the drivers, the distributed plan is a two-level
// aggregation:
// 1. Inner: GROUP BY (original_keys + distinct_args) - for deduplication
// 2. Outer: Regular aggregation without DISTINCT flag
// Both levels split into partial and final steps, so the deduplication runs on
// every driver. On one node the aggregation runs as one step, with a
// MarkDistinct when the aggregates' arguments differ.
TEST_F(DistinctAggregationTest, singleDistinctToGroupBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE(
        "Global aggregation with multiple DISTINCT aggregates on the same set of columns.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"b"}, {})
            .distributedAggregation({}, {"count(b)", "covar_pop(b, b)"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build());
  }

  {
    SCOPED_TRACE("Single DISTINCT aggregate with grouping keys.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate({"a"}, {"count(DISTINCT b)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
  }

  {
    SCOPED_TRACE("Multiple DISTINCT aggregates on the same set of columns.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)", "covar_pop(b, b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "DISTINCT aggregates with the same key set and different arguments.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"sum(DISTINCT b)", "max_by(DISTINCT b, a)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"sum(b)", "max_by(b, a)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"sum(b) filter (where m0)", "max_by(b, a) filter (where m0)"})
            .build());
  }
}

// Expression grouping keys and DISTINCT arguments are computed into columns
// below the inner deduplication.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithExpressionInputs) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("Expression-based grouping keys and distinct args.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a + 1"}, {"count(DISTINCT b + c)", "sum(DISTINCT b + c)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .project({"a + 1 as p0", "b + c as p1"})
            .distributedAggregation({"p0", "p1"}, {})
            .distributedAggregation({"p0"}, {"count(p1)", "sum(p1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"a + 1 as p0", "b + c as p1"})
            .singleAggregation(
                {"p0"}, {"count(DISTINCT p1)", "sum(DISTINCT p1)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "Same set of distinct args with different order and duplicates: (b, c) and (c, b) have the same set {b, c}.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a"},
                {"covar_pop(DISTINCT b, c)", "covar_samp(DISTINCT c, b)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b", "c"}, {})
            .distributedAggregation(
                {"a"}, {"covar_pop(b, c)", "covar_samp(c, b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"},
                {"covar_pop(DISTINCT b, c)", "covar_samp(DISTINCT c, b)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT argument overlap with grouping keys.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate({"b"}, {"covar_pop(DISTINCT b, c)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"b", "c"}, {})
            .distributedAggregation({"b"}, {"covar_pop(b, c)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"b"}, {"covar_pop(DISTINCT b, c)"})
            .build());
  }
}

// Distributed, an ordered outer aggregation runs as one step after the inner
// deduplication. On one node, MarkDistinct deduplicates, since one aggregate
// cannot be both DISTINCT and ordered. That includes an ordered DISTINCT
// aggregate over a grouping key, whose MarkDistinct is on the grouping keys.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE(
        "DISTINCT with ORDER BY where ORDER BY keys are a subset of distinct args.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"c"},
                               {"max_by(DISTINCT a, b ORDER BY a)",
                                "min_by(DISTINCT a, b ORDER BY b)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"c", "a", "b"}, {})
            .distributedSingleAggregation(
                {"c"}, {"max_by(a, b ORDER BY a)", "min_by(a, b ORDER BY b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"c", "a", "b"}, {"m0"})
            .singleAggregation(
                {"c"},
                {"max_by(a, b ORDER BY a) filter (where m0)",
                 "min_by(a, b ORDER BY b) filter (where m0)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT with ORDER BY and literal args.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"a"},
                               {"max_by(DISTINCT b, 1 ORDER BY b)",
                                "min_by(DISTINCT b, 2 ORDER BY b)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedSingleAggregation(
                {"a"}, {"max_by(b, 1 ORDER BY b)", "min_by(b, 2 ORDER BY b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"max_by(b, 1 ORDER BY b) filter (where m0)",
                 "min_by(b, 2 ORDER BY b) filter (where m0)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT over a grouping key with ORDER BY on one driver.");
    auto logicalPlan = parseSelect(
        "SELECT a, array_agg(DISTINCT a ORDER BY a) "
        "FROM (VALUES 1, 1, 2, 3, 3) AS t(a) "
        "GROUP BY a");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchValues<int32_t>({"a"}, {{1}, {1}, {2}, {3}, {3}})
            .markDistinct({"a"}, {"m0"})
            .singleAggregation(
                {"a"}, {"array_agg(a ORDER BY a) filter (where m0) as b"})
            .project({"a", "b"})
            .build());
    checkSameSingleNode(
        logicalPlan,
        {makeRowVector({
            makeFlatVector<int32_t>({1, 2, 3}),
            makeArrayVector<int32_t>({{1}, {2}, {3}}),
        })});
  }
}

// Literal arguments, and arguments that are grouping keys, add no
// deduplication key. When every aggregate is DISTINCT over grouping keys and
// literals, the inner deduplicates on the grouping keys alone. Without grouping
// keys, or beside a non-DISTINCT aggregate, the aggregation runs as one step.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithLiterals) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("DISTINCT aggregate with mixed column and literal args.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a"}, {"max_by(DISTINCT b, 1)", "min_by(DISTINCT b, 2)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"max_by(b, 1)", "min_by(b, 2)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"max_by(DISTINCT b, 1)", "min_by(DISTINCT b, 2)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT aggregate where all arguments are literals.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT 1)", "count(DISTINCT 2)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a"}, {})
            .streamingAggregation({"a"}, {"count(1)", "count(2)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(DISTINCT 2)"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .partialAggregation({"a"}, {})
            .localPartition({"a"})
            .finalAggregation()
            .streamingAggregation({"a"}, {"count(1)", "count(2)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT aggregates over grouping keys and literals.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a"},
                {"count(DISTINCT 1)", "count(DISTINCT a)", "sum(DISTINCT a)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedAggregation({"a"}, {})
            .streamingAggregation({"a"}, {"count(1)", "count(a)", "sum(a)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"},
                {"count(DISTINCT 1)", "count(DISTINCT a)", "sum(DISTINCT a)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT aggregate over a literal with no grouping keys.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate({}, {"count(DISTINCT 1)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedSingleAggregation({}, {"count(DISTINCT 1)"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({}, {"count(DISTINCT 1)"}).build());
  }

  {
    SCOPED_TRACE(
        "DISTINCT aggregate over a literal beside non-DISTINCT aggregates.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT 1)", "count(*)", "sum(c)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedSingleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(*)", "sum(c)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(*)", "sum(c)"})
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT over a non-deterministic grouping key.");
    auto logicalPlan = parseSelect(
        "SELECT r, count(DISTINCT r) "
        "FROM (SELECT rand() AS r FROM t) "
        "GROUP BY r");
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .project({"rand() as r"})
            .distributedAggregation({"r"}, {})
            .streamingAggregation({"r"}, {"count(r)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"rand() as r"})
            .singleAggregation({"r"}, {"count(DISTINCT r)"})
            .build());
  }
}

// A grouping key is part of every MarkDistinct key set, so a compound one has
// to reach MarkDistinct as a column like any other key.
TEST_F(DistinctAggregationTest, markDistinctCompoundGroupingKey) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"a + 1"}, {"count(DISTINCT b)", "sum(DISTINCT c)"})
          .build();

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"a + 1 as p0", "b", "c"})
          .markDistinct({"p0", "b"}, {"m0"})
          .markDistinct({"p0", "c"}, {"m1"})
          .singleAggregation(
              {"p0"},
              {"count(b) filter (where m0)", "sum(c) filter (where m1)"})
          .build());
}

// DISTINCT aggregates over different arguments get a MarkDistinct per key set.
// Distributed, each MarkDistinct follows a shuffle on its keys, so the masked
// aggregation splits into partial and final steps.
TEST_F(DistinctAggregationTest, markDistinctDifferentArgSets) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"a"}, {"count(DISTINCT b)", "sum(DISTINCT d % 5)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .project({"a", "b as p0", "d % 5 as p1"})
          .distributedMarkDistinct({"a", "p0"}, {"m0"})
          .distributedMarkDistinct({"a", "p1"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"count(p0) filter (where m0)", "sum(p1) filter (where m1)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"a", "b", "d % 5 as p0"})
          .markDistinct({"a", "b"}, {"m0"})
          .markDistinct({"a", "p0"}, {"m1"})
          .singleAggregation(
              {"a"},
              {"count(b) filter (where m0)", "sum(p0) filter (where m1)"})
          .build());
}

// A global aggregation marks each key set across workers, then splits.
TEST_F(DistinctAggregationTest, markDistinctGlobalWithMultipleSets) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({}, {"count(DISTINCT b)", "sum(DISTINCT d % 5)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .project({"b as p0", "d % 5 as p1"})
          .distributedMarkDistinct({"p0"}, {"m0"})
          .distributedMarkDistinct({"p1"}, {"m1"})
          .partialAggregation(
              {}, {"count(p0) filter (where m0)", "sum(p1) filter (where m1)"})
          .shuffle()
          .localGather()
          .finalAggregation()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"b", "d % 5 as p0"})
          .markDistinct({"b"}, {"m0"})
          .markDistinct({"p0"}, {"m1"})
          .singleAggregation(
              {}, {"count(b) filter (where m0)", "sum(p0) filter (where m1)"})
          .build());
}

// A non-DISTINCT aggregate reads every row, with no marker.
TEST_F(DistinctAggregationTest, markDistinctMixedDistinctAndNonDistinct) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {"a"}, {"count(DISTINCT b)", "sum(DISTINCT d % 5)", "avg(b)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .project({"a", "b as p0", "d % 5 as p1"})
          .distributedMarkDistinct({"a", "p0"}, {"m0"})
          .distributedMarkDistinct({"a", "p1"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"count(p0) filter (where m0)",
               "sum(p1) filter (where m1)",
               "avg(p0)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"a", "b", "d % 5 as p0"})
          .markDistinct({"a", "b"}, {"m0"})
          .markDistinct({"a", "p0"}, {"m1"})
          .singleAggregation(
              {"a"},
              {"count(b) filter (where m0)",
               "sum(p0) filter (where m1)",
               "avg(b)"})
          .build());
}

TEST_F(DistinctAggregationTest, markDistinctPreGroupedInput) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan = parseSelect(
      "SELECT q.a, count(DISTINCT q.d), sum(q.z) "
      "FROM (SELECT a, max(b) AS d, sum(c) AS z FROM t GROUP BY a) q "
      "GROUP BY q.a");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/1),
      matchScan("t")
          .singleAggregation({"a"}, {"max(b)", "sum(c)"})
          .markDistinct({"a", "d"}, {"m0"})
          .streamingAggregation({"a"}, {"count(d) filter (where m0)", "sum(z)"})
          .build());

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .partialAggregation({"a"}, {"max(b)", "sum(c)"})
          .localPartition({"a"})
          .finalAggregation()
          .markDistinct({"a", "d"}, {"m0"})
          .streamingAggregation({"a"}, {"count(d) filter (where m0)", "sum(z)"})
          .build());
}

// Distributed, DISTINCT aggregates deduplicate on every driver first when
// bringing each group together would move rows, and either the aggregation has
// no grouping keys or a global grouping set, its groups are too few to occupy
// the drivers, or it has grouping keys and every aggregate is DISTINCT, with no
// FILTER, over those keys and literals. Markers serve only an aggregation that
// then splits. Otherwise each group is brought together and deduplicated where
// it lands.
TEST_F(DistinctAggregationTest, distinctStrategy) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()))
      ->setStats(
          1'000'000,
          {{"a", {.numDistinct = 4}},
           {"b", {.numDistinct = 100'000}},
           {"c", {.numDistinct = 100'000}}});
  testConnector_->addTable("u", ROW({"a", "b", "d"}, BIGINT()))
      ->setStats(
          1'000'000,
          {{"a", {.numDistinct = 1'000}},
           {"b", {.numDistinct = 100'000}},
           {"d", {.numDistinct = 100'000}}});
  testConnector_->addTable(
      "v",
      ROW({"a", "b"}, BIGINT()),
      {
          {std::string{connector::TestConnectorMetadata::kCollectStatistics},
           Variant(false)},
      });
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
    testConnector_->dropTableIfExists("u");
    testConnector_->dropTableIfExists("v");
  };

  {
    SCOPED_TRACE("Few groups");
    auto logicalPlan =
        parseSelect("SELECT a, count(DISTINCT b) FROM t GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/8),
        matchScan("t")
            .partialAggregation({"a", "b"}, {})
            .localPartition({"a", "b"})
            .finalAggregation()
            .partialAggregation({"a"}, {"count(b)"})
            .localPartition({"a"})
            .finalAggregation()
            .build());
  }

  {
    SCOPED_TRACE("Few groups, two argument sets");
    auto logicalPlan = parseSelect(
        "SELECT a, count(DISTINCT b), count(DISTINCT c) FROM t GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0"})
            .distributedMarkDistinct({"a", "c"}, {"m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(c) filter (where m1)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "c"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(c) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE("Partials that do not reduce");
    auto logicalPlan = parseSelect(
        "SELECT a, array_agg(DISTINCT b), array_agg(DISTINCT c) "
        "FROM t "
        "GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a", "c"})
            .markDistinct({"a", "c"}, {"m1"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"},
                {"array_agg(b) filter (where m0)",
                 "array_agg(c) filter (where m1)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "c"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"array_agg(b) filter (where m0)",
                 "array_agg(c) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE("Many groups");
    auto logicalPlan =
        parseSelect("SELECT a, count(DISTINCT b) FROM u GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("u")
            .distributedSingleAggregation({"a"}, {"count(DISTINCT b)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
  }

  {
    SCOPED_TRACE("Many groups, two argument sets");
    auto logicalPlan = parseSelect(
        "SELECT a, count(DISTINCT b), count(DISTINCT d) FROM u GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("u")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a", "d"})
            .markDistinct({"a", "d"}, {"m1"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(d) filter (where m1)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "d"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(d) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE("Many groups, literal argument");
    auto logicalPlan =
        parseSelect("SELECT a, count(DISTINCT 1) FROM u GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("u")
            .distributedAggregation({"a"}, {})
            .streamingAggregation({"a"}, {"count(1)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u").singleAggregation({"a"}, {"count(DISTINCT 1)"}).build());
  }

  {
    SCOPED_TRACE("Global grouping set");
    auto logicalPlan = parseSelect(
        "SELECT a, count(DISTINCT b) AS c FROM u GROUP BY ROLLUP(a)");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("u")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .distributedAggregation({"a", "gid", "b"}, {})
            .distributedAggregation({"a", "gid"}, {"count(b) as c"})
            .project({"a", "c"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .singleAggregation({"a", "gid"}, {"count(DISTINCT b) as c"})
            .project({"a", "c"})
            .build());
  }

  {
    SCOPED_TRACE("Global grouping set, literal argument");
    auto logicalPlan = parseSelect(
        "SELECT a, count(DISTINCT 1) AS c FROM u GROUP BY ROLLUP(a)");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("u")
            .groupId({{"a"}, {}}, {}, "gid")
            .distributedAggregation({"a", "gid"}, {})
            .gather()
            .streamingAggregation({"a", "gid"}, {"count(1) as c"})
            .project({"a", "c"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .groupId({{"a"}, {}}, {}, "gid")
            .singleAggregation({"a", "gid"}, {"count(DISTINCT 1) as c"})
            .project({"a", "c"})
            .build());
  }

  {
    SCOPED_TRACE("Unknown group count");
    auto logicalPlan =
        parseSelect("SELECT a, count(DISTINCT b) FROM v GROUP BY a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("v")
            .distributedSingleAggregation({"a"}, {"count(DISTINCT b)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("v").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
  }

  {
    SCOPED_TRACE("Grouped input");
    auto logicalPlan = parseSelect(
        "SELECT w.a, count(DISTINCT w.d) "
        "FROM (SELECT a, max(b) AS d FROM t GROUP BY a) w "
        "GROUP BY w.a");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan, runnerOptions_, optimizerOptions_).plan,
        matchScan("t")
            .distributedAggregation({"a"}, {"max(b) as d"})
            .streamingAggregation({"a"}, {"count(DISTINCT d)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as d"})
            .streamingAggregation({"a"}, {"count(DISTINCT d)"})
            .build());
  }
}

// A multi-argument DISTINCT aggregate marks on all its arguments.
TEST_F(DistinctAggregationTest, markDistinctMultiArgAggregates) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"a"}, {"covar_pop(DISTINCT b, c)", "count(DISTINCT d)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .distributedMarkDistinct({"a", "b", "c"}, {"m0"})
          .distributedMarkDistinct({"a", "d"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"covar_pop(b, c) filter (where m0)",
               "count(d) filter (where m1)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "b", "c"}, {"m0"})
          .markDistinct({"a", "d"}, {"m1"})
          .singleAggregation(
              {"a"},
              {"covar_pop(b, c) filter (where m0)",
               "count(d) filter (where m1)"})
          .build());
}

// DISTINCT aggregates with the same key set share a marker.
TEST_F(DistinctAggregationTest, markDistinctSharedMarkers) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE(
        "DISTINCT aggregates with the same set of non-grouping-key arguments share a single marker column.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"b"},
                {"count(DISTINCT c)", "covar_pop(DISTINCT b, c)", "sum(c)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"b", "c"}, {"m0"})
            .distributedAggregation(
                {"b"},
                {"count(c) filter (where m0)",
                 "covar_pop(b, c) filter (where m0)",
                 "sum(c)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"b", "c"}, {"m0"})
            .singleAggregation(
                {"b"},
                {"count(c) filter (where m0)",
                 "covar_pop(b, c) filter (where m0)",
                 "sum(c)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "DISTINCT args overlapping with grouping keys are deduplicated in MarkDistinct keys.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"b"}, {"covar_pop(DISTINCT b, c)", "count(DISTINCT b)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    // count(DISTINCT b) stays DISTINCT, so the aggregation runs as one step
    // and each group is brought together first.
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"b"})
            .localPartition({"b", "c"})
            .markDistinct({"b", "c"}, {"m0"})
            .localPartition({"b"})
            .singleAggregation(
                {"b"},
                {"covar_pop(b, c) filter (where m0)", "count(DISTINCT b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"b", "c"}, {"m0"})
            .singleAggregation(
                {"b"},
                {"covar_pop(b, c) filter (where m0)", "count(DISTINCT b)"})
            .build());
  }
}

// An ordered aggregate runs as one step, so each group is brought together
// and marked there.
TEST_F(DistinctAggregationTest, markDistinctOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("GroupBy with DISTINCT + ORDER BY via MarkDistinct.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"a"},
                               {"array_agg(DISTINCT b ORDER BY b)",
                                "array_agg(DISTINCT d % 5 ORDER BY d % 5)",
                                "array_agg(b ORDER BY b)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .project({"a", "b", "d % 5 as p0"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a", "p0"})
            .markDistinct({"a", "p0"}, {"m1"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"},
                {"array_agg(b ORDER BY b) filter (where m0)",
                 "array_agg(p0 ORDER BY p0) filter (where m1)",
                 "array_agg(b ORDER BY b)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"a", "b", "d % 5 as p0"})
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "p0"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"array_agg(b ORDER BY b) filter (where m0)",
                 "array_agg(p0 ORDER BY p0) filter (where m1)",
                 "array_agg(b ORDER BY b)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "Global aggregation with DISTINCT + ORDER BY via MarkDistinct.");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {},
                               {"array_agg(DISTINCT b ORDER BY b)",
                                "array_agg(DISTINCT d % 5 ORDER BY d % 5)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .gather()
            .project({"b", "d % 5 as p0"})
            .localPartition({"b"})
            .markDistinct({"b"}, {"m0"})
            .localPartition({"p0"})
            .markDistinct({"p0"}, {"m1"})
            .localGather()
            .singleAggregation(
                {},
                {"array_agg(b ORDER BY b) filter (where m0)",
                 "array_agg(p0 ORDER BY p0) filter (where m1)"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"b", "d % 5 as p0"})
            .markDistinct({"b"}, {"m0"})
            .markDistinct({"p0"}, {"m1"})
            .singleAggregation(
                {},
                {"array_agg(b ORDER BY b) filter (where m0)",
                 "array_agg(p0 ORDER BY p0) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE("Ordered aggregate beside a DISTINCT aggregate.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "array_agg(c ORDER BY c)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "array_agg(c ORDER BY c)"})
            .gather()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "array_agg(c ORDER BY c)"})
            .build());
  }
}

// Literal arguments are not MarkDistinct keys. Beside a DISTINCT aggregate with
// a column argument outside the grouping keys, a DISTINCT aggregate whose
// column arguments are all grouping keys stays DISTINCT, so the aggregation
// runs as one step and each group is brought together first.
TEST_F(DistinctAggregationTest, markDistinctLiterals) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("Literal in args alongside different DISTINCT column sets.");
    // The literal should not be included as MarkDistinct keys.
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "max_by(DISTINCT d, 1)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0"})
            .distributedMarkDistinct({"a", "d"}, {"m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "max_by(d, 1) filter (where m1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "d"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "max_by(d, 1) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "DISTINCT aggregate whose column args are all grouping keys plus a literal.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "max_by(DISTINCT a, 1)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "max_by(DISTINCT a, 1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "max_by(DISTINCT a, 1)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "DISTINCT aggregate with all-literal args alongside DISTINCT aggregate with column args.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "count(DISTINCT 1)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "all-literal DISTINCT with FILTER + column DISTINCT → one MarkDistinct only for column DISTINCT");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a"},
                {"count(DISTINCT b)", "count(DISTINCT 1) FILTER (WHERE d > 0)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .project({"a", "b", "d > 0 as p0"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "count(DISTINCT 1) filter (where p0)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"a", "b", "d > 0 as p0"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "count(DISTINCT 1) filter (where p0)"})
            .build());
  }
}

// A key set that contains the previous key set reuses its placement, with no
// exchange between the two MarkDistincts.
TEST_F(DistinctAggregationTest, multipleMarkDistinctWithNoShuffleInBetween) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"a"}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, c)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .shuffle({"a", "b"})
          .localPartition({"a", "b"})
          .markDistinct({"a", "b"}, {"m0"})
          .markDistinct({"a", "b", "c"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"count(b) filter (where m0)",
               "covar_pop(b, c) filter (where m1)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "b"}, {"m0"})
          .markDistinct({"a", "b", "c"}, {"m1"})
          .singleAggregation(
              {"a"},
              {"count(b) filter (where m0)",
               "covar_pop(b, c) filter (where m1)"})
          .build());
}

// Each FILTER on a key set gets a marker of its own.
TEST_F(DistinctAggregationTest, markDistinctFilterDifferentArgSets) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d", "e"},
          {BIGINT(), DOUBLE(), BIGINT(), BOOLEAN(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("same key set, different filters → one MarkDistinct");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"a"},
                               {"count(DISTINCT b) FILTER (WHERE d)",
                                "count(DISTINCT b) FILTER (WHERE e)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1", "m2"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(b) filter (where m2)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1", "m2"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(b) filter (where m2)"})
            .build());
  }

  {
    SCOPED_TRACE("different key sets → separate MarkDistincts");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"a"},
                               {"count(DISTINCT b) FILTER (WHERE d)",
                                "count(DISTINCT c) FILTER (WHERE e)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedMarkDistinct({"a", "c"}, {"m2", "m3"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(c) filter (where m3)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .markDistinct({"a", "c"}, {"m2", "m3"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(c) filter (where m3)"})
            .build());
  }
}

// A FILTER on a global DISTINCT aggregate gets its own marker.
TEST_F(DistinctAggregationTest, markDistinctFilterGlobalAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .aggregate({}, {"count(DISTINCT a) FILTER (WHERE b)"})
                         .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .distributedMarkDistinct({"a"}, {"m0", "m1"})
          .partialAggregation({}, {"count(a) filter (where m1)"})
          .shuffle()
          .localGather()
          .finalAggregation()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a"}, {"m0", "m1"})
          .singleAggregation({}, {"count(a) filter (where m1)"})
          .build());
}

// Aggregates with the same key set and FILTER share a marker, and an unfiltered
// one reads the no-mask marker.
TEST_F(DistinctAggregationTest, markDistinctFilterSharedMarkers) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE("same args + same filter → shared marker");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate(
                               {"a"},
                               {"count(DISTINCT b) FILTER (WHERE c)",
                                "sum(DISTINCT b) FILTER (WHERE c)"})
                           .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "sum(b) filter (where m1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "sum(b) filter (where m1)"})
            .build());
  }

  {
    SCOPED_TRACE("filtered + unfiltered same args → use no-mask marker");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate(
                {"a"},
                {"count(DISTINCT b)", "count(DISTINCT b) FILTER (WHERE c)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(b) filter (where m1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(b) filter (where m1)"})
            .build());
  }
}

// An ordered DISTINCT aggregate with a FILTER runs as one step, so each group
// is brought together and marked there.
TEST_F(DistinctAggregationTest, markDistinctFilterOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {"a"}, {"array_agg(DISTINCT b ORDER BY b) FILTER (WHERE c)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .shuffle({"a"})
          .localPartition({"a", "b"})
          .markDistinct({"a", "b"}, {"m0", "m1"})
          .localPartition({"a"})
          .singleAggregation(
              {"a"}, {"array_agg(b ORDER BY b) filter (where m1)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "b"}, {"m0", "m1"})
          .singleAggregation(
              {"a"}, {"array_agg(b ORDER BY b) filter (where m1)"})
          .build());
}

// A non-DISTINCT aggregate keeps its own FILTER.
TEST_F(DistinctAggregationTest, markDistinctFilterMixedDistinctAndNonDistinct) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d", "e"},
          {BIGINT(), DOUBLE(), BIGINT(), BOOLEAN(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {"a"},
              {"sum(b) FILTER (WHERE e)", "count(DISTINCT c) FILTER (WHERE d)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .distributedMarkDistinct({"a", "c"}, {"m0", "m1"})
          .distributedAggregation(
              {"a"}, {"sum(b) filter (where e)", "count(c) filter (where m1)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "c"}, {"m0", "m1"})
          .singleAggregation(
              {"a"}, {"sum(b) filter (where e)", "count(c) filter (where m1)"})
          .build());
}

TEST_F(DistinctAggregationTest, markDistinctFilterRedundantKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  // Distinct args equal grouping keys: aggregation's GROUP BY already
  // partitions on those columns, so DISTINCT is kept on the aggregate and no
  // MarkDistinct is added.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"a"}, {"count(DISTINCT a) FILTER (WHERE b)"})
          .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .distributedSingleAggregation(
              {"a"}, {"count(DISTINCT a) filter (where b)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .singleAggregation({"a"}, {"count(DISTINCT a) filter (where b)"})
          .build());
}

TEST_F(DistinctAggregationTest, markDistinctFilterExpressionCondition) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BOOLEAN()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  // Two filters on the same distinct key set: one boolean column, one
  // expression. Verifies expression filters are materialized into a Project
  // before MarkDistinct and that both kinds fold into one MarkDistinct.
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .aggregate(
                             {"a"},
                             {"count(DISTINCT b) FILTER (WHERE d)",
                              "count(DISTINCT b) FILTER (WHERE c > 0.0)"})
                         .build();
  auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("t")
          .project({"a", "b", "d", "c > 0.0"})
          .distributedMarkDistinct({"a", "b"}, {"m0", "m1", "m2"})
          .distributedAggregation(
              {"a"},
              {"count(b) filter (where m1)", "count(b) filter (where m2)"})
          .shuffle()
          .build());
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"a", "b", "d", "c > 0.0"})
          .markDistinct({"a", "b"}, {"m0", "m1", "m2"})
          .singleAggregation(
              {"a"},
              {"count(b) filter (where m1)", "count(b) filter (where m2)"})
          .build());
}

// Beside a DISTINCT aggregate with a column argument outside the grouping keys,
// an all-literal DISTINCT aggregate stays DISTINCT, so the aggregation runs as
// one step and each group is brought together first.
TEST_F(
    DistinctAggregationTest,
    markDistinctAllLiteralDistinctMixColumnDistinct) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  {
    SCOPED_TRACE(
        "Global aggregation mixing column DISTINCT and all-literal DISTINCT.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({}, {"count(DISTINCT b)", "count(DISTINCT 1)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .gather()
            .localPartition({"b"})
            .markDistinct({"b"}, {"m0"})
            .localGather()
            .singleAggregation(
                {}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"b"}, {"m0"})
            .singleAggregation(
                {}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
  }

  {
    SCOPED_TRACE(
        "Grouped aggregation mixing column DISTINCT and all-literal DISTINCT.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT b)", "count(DISTINCT 1)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
  }

  {
    SCOPED_TRACE("Grouped aggregation with the all-literal DISTINCT first.");
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("t")
            .aggregate({"a"}, {"count(DISTINCT 1)", "count(DISTINCT b)"})
            .build();
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a", "b"})
            .markDistinct({"a", "b"}, {"m0"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(b) filter (where m0)"})
            .shuffle()
            .build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(b) filter (where m0)"})
            .build());
  }
}

// ROLLUP with a DISTINCT aggregate, publishing the raw group-id column.
TEST_F(DistinctAggregationTest, groupingSetsDistinctToGroupBy) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .rollup({"a"}, {"count(DISTINCT b) as cnt"}, "gid")
                         .build();

  // Distributed plan. The group id is a plain key of the inner
  // deduplication, and only the outer aggregation emits the global set's row.
  {
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .distributedAggregation({"a", "gid", "b"}, {})
            .distributedAggregation({"a", "gid"}, {"count(b) as cnt"})
            .project({"a", "cnt", "gid"})
            .gather()
            .build());
  }

  // Single-node plan: a single aggregation computes DISTINCT natively.
  {
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(
        plan,
        matchScan("t")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .singleAggregation({"a", "gid"}, {"count(DISTINCT b) as cnt"})
            .project({"a", "cnt", "gid"})
            .build());
  }
}

TEST_F(DistinctAggregationTest, groupingSetsDistinctToMarkDistinct) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan = parseSelect(
      "SELECT a, count(DISTINCT b) AS a0, sum(DISTINCT c) AS a1 "
      "FROM t GROUP BY ROLLUP(a)");

  // DISTINCT lowers to MarkDistinct.
  {
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(
        plan,
        matchScan("t")
            .groupId({{"a"}, {}}, {"b", "c"}, "gid")
            .markDistinct({"a", "gid", "b"}, {"m0"})
            .markDistinct({"a", "gid", "c"}, {"m1"})
            .singleAggregation(
                {"a", "gid"},
                {"count(b) filter (where m0) as a0",
                 "sum(c) filter (where m1) as a1"})
            .project({"a", "a0", "a1"})
            .build());
  }

  {
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);

    // Each MarkDistinct follows a shuffle on its keys, and the masked
    // aggregation splits with the global set.
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .groupId({{"a"}, {}}, {"b", "c"}, "gid")
            .distributedMarkDistinct({"a", "gid", "b"}, {"m0"})
            .distributedMarkDistinct({"a", "gid", "c"}, {"m1"})
            .distributedAggregation(
                {"a", "gid"},
                {"count(b) filter (where m0) as a0",
                 "sum(c) filter (where m1) as a1"})
            .project({"a", "a0", "a1"})
            .gather()
            .build());
  }
}

// DISTINCT aggregate combined with ORDER BY and grouping sets without a global
// set. ORDER BY forces the result-producing aggregation to single-step.
TEST_F(DistinctAggregationTest, groupingSetsDistinctWithOrderBy) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {{"a"}, {"b"}}, {"array_agg(DISTINCT c ORDER BY c) as a0"}, "gid")
          .build();

  // Distributed plan.
  {
    auto plan = planVelox(logicalPlan, runnerOptions_, optimizerOptions_);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchScan("t")
            .groupId({{"a"}, {"b"}}, {"c"}, "gid")
            .distributedAggregation({"a", "b", "gid", "c"}, {})
            .shuffle()
            .localPartition()
            .singleAggregation(
                {"a", "b", "gid"}, {"array_agg(c ORDER BY c) as a0"})
            .project({"a", "b", "a0", "gid"})
            .gather()
            .build());
  }

  // Single-node plan: MarkDistinct deduplicates for the ordered aggregate.
  {
    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(
        plan,
        matchScan("t")
            .groupId({{"a"}, {"b"}}, {"c"}, "gid")
            .markDistinct({"a", "b", "gid", "c"}, {"m0"})
            .singleAggregation(
                {"a", "b", "gid"},
                {"array_agg(c ORDER BY c) filter (where m0) as a0"})
            .project({"a", "b", "a0", "gid"})
            .build());
  }
}

} // namespace
} // namespace facebook::axiom::optimizer

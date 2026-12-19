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
 protected:
  void SetUp() override {
    test::QueryTestBase::SetUp();
    optimizerOptions_.alwaysPlanPartialAggregation = true;
  }
};

// Verifies that when all aggregates are DISTINCT with the same input columns
// and no filters, and the groups are too few to occupy the drivers, the
// distributed plan is a two-level aggregation:
// 1. Inner: GROUP BY (original_keys + distinct_args) - for deduplication
// 2. Outer: Regular aggregation without DISTINCT flag
// Both levels split into partial and final steps, so the deduplication runs on
// every driver.
TEST_F(DistinctAggregationTest, singleDistinctToGroupBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));

  {
    // Global aggregation with multiple DISTINCT aggregates on the same set of
    // columns.
    const std::string query =
        "SELECT count(DISTINCT b), covar_pop(DISTINCT b, b) FROM t";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"b"}, {})
            .distributedAggregation({}, {"count(b)", "covar_pop(b, b)"})
            .build());
  }

  {
    // Single DISTINCT aggregate with grouping keys.
    const std::string query = "SELECT a, count(DISTINCT b) FROM t GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)"})
            .shuffle()
            .build());
  }

  {
    // Multiple DISTINCT aggregates on the same set of columns.
    const std::string query =
        "SELECT a, count(DISTINCT b), covar_pop(DISTINCT b, b) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"count(DISTINCT b)", "covar_pop(DISTINCT b, b)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)", "covar_pop(b, b)"})
            .shuffle()
            .build());
  }
}

// Expression grouping keys and DISTINCT arguments are computed into columns
// below the inner deduplication.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithExpressionInputs) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));

  {
    // Expression-based grouping keys and distinct args.
    const std::string query =
        "SELECT a + 1, count(DISTINCT b + c), sum(DISTINCT b + c) "
        "FROM t "
        "GROUP BY a + 1";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"a + 1 as p0", "b + c as p1"})
            .singleAggregation(
                {"p0"}, {"count(DISTINCT p1)", "sum(DISTINCT p1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .project({"a + 1 as p0", "b + c as p1"})
            .distributedAggregation({"p0", "p1"}, {})
            .distributedAggregation({"p0"}, {"count(p1)", "sum(p1)"})
            .shuffle()
            .build());
  }

  {
    // Same set of distinct args with different order and duplicates: (b, c) and
    // (c, b) have the same set {b, c}.
    const std::string query =
        "SELECT a, covar_pop(DISTINCT b, c), covar_samp(DISTINCT c, b) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"},
                {"covar_pop(DISTINCT b, c)", "covar_samp(DISTINCT c, b)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b", "c"}, {})
            .distributedAggregation(
                {"a"}, {"covar_pop(b, c)", "covar_samp(c, b)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT argument overlap with grouping keys.
    const std::string query =
        "SELECT b, covar_pop(DISTINCT b, c) "
        "FROM t "
        "GROUP BY b";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"b"}, {"covar_pop(DISTINCT b, c)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"b", "c"}, {})
            .distributedAggregation({"b"}, {"covar_pop(b, c)"})
            .shuffle()
            .build());
  }
}

// Distributed, an ordered outer aggregation runs as one step after the inner
// deduplication. On one node, MarkDistinct deduplicates, since one aggregate
// cannot be both DISTINCT and ordered.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));

  {
    // DISTINCT with ORDER BY where ORDER BY keys are a subset of distinct args.
    const std::string query =
        "SELECT c, max_by(DISTINCT a, b ORDER BY a), min_by(DISTINCT a, b ORDER BY b) "
        "FROM t "
        "GROUP BY c";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"c", "a", "b"}, {"m0"})
            .singleAggregation(
                {"c"},
                {"max_by(a, b ORDER BY a) filter (where m0)",
                 "min_by(a, b ORDER BY b) filter (where m0)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"c", "a", "b"}, {})
            .distributedSingleAggregation(
                {"c"}, {"max_by(a, b ORDER BY a)", "min_by(a, b ORDER BY b)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT with ORDER BY and literal args.
    const std::string query =
        "SELECT a, max_by(DISTINCT b, 1 ORDER BY b), min_by(DISTINCT b, 2 ORDER BY b) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"max_by(b, 1 ORDER BY b) filter (where m0)",
                 "min_by(b, 2 ORDER BY b) filter (where m0)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedSingleAggregation(
                {"a"}, {"max_by(b, 1 ORDER BY b)", "min_by(b, 2 ORDER BY b)"})
            .shuffle()
            .build());
  }
}

// Literal arguments are not deduplication keys.
TEST_F(DistinctAggregationTest, singleDistinctToGroupByWithLiterals) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));

  {
    // DISTINCT aggregate with mixed column and literal args.
    const std::string query =
        "SELECT a, max_by(DISTINCT b, 1), min_by(DISTINCT b, 2) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"max_by(DISTINCT b, 1)", "min_by(DISTINCT b, 2)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"max_by(b, 1)", "min_by(b, 2)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT aggregate where all arguments are literals.
    // TODO: A DISTINCT aggregate whose arguments are all constants sees one
    // value per group. Compute it without aggregating, e.g. count(DISTINCT 1)
    // is 1 in every group.
    const std::string query =
        "SELECT a, count(DISTINCT 1), count(DISTINCT 2) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(DISTINCT 2)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .singleAggregation(
                {"a"}, {"count(DISTINCT 1)", "count(DISTINCT 2)"})
            .gather()
            .build());
  }
}

// A grouping key is part of every MarkDistinct key set, so a compound one has
// to reach MarkDistinct as a column like any other key.
TEST_F(DistinctAggregationTest, markDistinctCompoundGroupingKey) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), DOUBLE()}));

  const std::string query =
      "SELECT a + 1, count(DISTINCT b), sum(DISTINCT c) "
      "FROM t "
      "GROUP BY a + 1";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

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

  const std::string query =
      "SELECT a, count(DISTINCT b), sum(DISTINCT d % 5) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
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
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .project({"a", "b as p0", "d % 5 as p1"})
          .distributedMarkDistinct({"a", "p0"}, {"m0"})
          .distributedMarkDistinct({"a", "p1"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"count(p0) filter (where m0)", "sum(p1) filter (where m1)"})
          .shuffle()
          .build());
}

// A global aggregation marks each key set across workers, then splits.
TEST_F(DistinctAggregationTest, markDistinctGlobalWithMultipleSets) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  const std::string query =
      "SELECT count(DISTINCT b), sum(DISTINCT d % 5) "
      "FROM t";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"b", "d % 5 as p0"})
          .markDistinct({"b"}, {"m0"})
          .markDistinct({"p0"}, {"m1"})
          .singleAggregation(
              {}, {"count(b) filter (where m0)", "sum(p0) filter (where m1)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .project({"b as p0", "d % 5 as p1"})
          .distributedMarkDistinct({"p0"}, {"m0"})
          .distributedMarkDistinct({"p1"}, {"m1"})
          .distributedAggregation(
              {}, {"count(p0) filter (where m0)", "sum(p1) filter (where m1)"})
          .build());
}

// A non-DISTINCT aggregate reads every row, with no marker.
TEST_F(DistinctAggregationTest, markDistinctMixedDistinctAndNonDistinct) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  const std::string query =
      "SELECT a, count(DISTINCT b), sum(DISTINCT d % 5), avg(b) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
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
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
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
}

TEST_F(DistinctAggregationTest, markDistinctPreGroupedInput) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  const std::string query =
      "SELECT q.a, count(DISTINCT q.d), sum(q.z) "
      "FROM (SELECT a, max(b) AS d, sum(c) AS z FROM t GROUP BY a) q "
      "GROUP BY q.a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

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
          .localAggregation({"a"}, {"max(b)", "sum(c)"})
          .markDistinct({"a", "d"}, {"m0"})
          .streamingAggregation({"a"}, {"count(d) filter (where m0)", "sum(z)"})
          .build());
}

// Distributed, DISTINCT aggregates deduplicate on every driver first when
// bringing each group together would move rows, and either the aggregation has
// no grouping keys or a global grouping set, or its groups are too few to
// occupy the drivers. Markers serve only an aggregation that then splits.
// Otherwise each group is brought together and deduplicated where it lands.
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

  {
    // Few groups.
    const std::string query = "SELECT a, count(DISTINCT b) FROM t GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/8),
        matchScan("t")
            .localAggregation({"a", "b"}, {})
            .localAggregation({"a"}, {"count(b)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a", "b"}, {})
            .distributedAggregation({"a"}, {"count(b)"})
            .gather()
            .build());
  }

  {
    // Few groups, two argument sets.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT c) FROM t GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "c"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(c) filter (where m1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0"})
            .distributedMarkDistinct({"a", "c"}, {"m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(c) filter (where m1)"})
            .gather()
            .build());
  }

  {
    // Partials that do not reduce.
    const std::string query =
        "SELECT a, array_agg(DISTINCT b), array_agg(DISTINCT c) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "c"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"array_agg(b) filter (where m0)",
                 "array_agg(c) filter (where m1)"})
            .gather()
            .build());
  }

  {
    // Many groups.
    const std::string query = "SELECT a, count(DISTINCT b) FROM u GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("u")
            .distributedSingleAggregation({"a"}, {"count(DISTINCT b)"})
            .gather()
            .build());
  }

  {
    // Many groups, two argument sets.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT d) FROM u GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "d"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(d) filter (where m1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("u")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "d"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(d) filter (where m1)"})
            .gather()
            .build());
  }

  {
    // Global grouping set.
    const std::string query =
        "SELECT a, count(DISTINCT b) AS c FROM u GROUP BY ROLLUP(a)";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .singleAggregation({"a", "gid"}, {"count(DISTINCT b) as c"})
            .project({"a", "c"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("u")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .distributedAggregation({"a", "gid", "b"}, {})
            .distributedAggregation({"a", "gid"}, {"count(b) as c"})
            .project({"a", "c"})
            .gather()
            .build());
  }

  {
    // Unknown group count.
    const std::string query = "SELECT a, count(DISTINCT b) FROM v GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("v").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("v")
            .distributedSingleAggregation({"a"}, {"count(DISTINCT b)"})
            .gather()
            .build());
  }

  {
    // Grouped input.
    const std::string query =
        "SELECT w.a, count(DISTINCT w.d) "
        "FROM (SELECT a, max(b) AS d FROM t GROUP BY a) w "
        "GROUP BY w.a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as d"})
            .streamingAggregation({"a"}, {"count(DISTINCT d)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a"}, {"max(b) as d"})
            .streamingAggregation({"a"}, {"count(DISTINCT d)"})
            .gather()
            .build());
  }
}

// A multi-argument DISTINCT aggregate marks on all its arguments.
TEST_F(DistinctAggregationTest, markDistinctMultiArgAggregates) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  const std::string query =
      "SELECT a, covar_pop(DISTINCT b, c), count(DISTINCT d) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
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
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedMarkDistinct({"a", "b", "c"}, {"m0"})
          .distributedMarkDistinct({"a", "d"}, {"m1"})
          .distributedAggregation(
              {"a"},
              {"covar_pop(b, c) filter (where m0)",
               "count(d) filter (where m1)"})
          .shuffle()
          .build());
}

// DISTINCT aggregates with the same key set share a marker.
TEST_F(DistinctAggregationTest, markDistinctSharedMarkers) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  {
    // DISTINCT aggregates with the same set of non-grouping-key arguments share
    // a single marker column.
    const std::string query =
        "SELECT b, count(DISTINCT c), covar_pop(DISTINCT b, c), sum(c) "
        "FROM t "
        "GROUP BY b";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"b", "c"}, {"m0"})
            .distributedAggregation(
                {"b"},
                {"count(c) filter (where m0)",
                 "covar_pop(b, c) filter (where m0)",
                 "sum(c)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT args overlapping with grouping keys are deduplicated in
    // MarkDistinct keys.
    const std::string query =
        "SELECT b, covar_pop(DISTINCT b, c), count(DISTINCT b) "
        "FROM t "
        "GROUP BY b";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    // count(DISTINCT b) stays DISTINCT, so the aggregation runs as one step
    // and each group is brought together first.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"b", "c"}, {"m0"})
            .singleAggregation(
                {"b"},
                {"covar_pop(b, c) filter (where m0)", "count(DISTINCT b)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"b"})
            .localPartition({"b"})
            .markDistinct({"b", "c"}, {"m0"})
            .singleAggregation(
                {"b"},
                {"covar_pop(b, c) filter (where m0)", "count(DISTINCT b)"})
            .shuffle()
            .build());
  }
}

// An ordered aggregate runs as one step, so each group is brought together
// and marked there.
TEST_F(DistinctAggregationTest, markDistinctOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  {
    // GroupBy with DISTINCT + ORDER BY via MarkDistinct.
    const std::string query =
        "SELECT a, array_agg(DISTINCT b ORDER BY b), array_agg(DISTINCT d % 5 ORDER BY d % 5), array_agg(b ORDER BY b) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .project({"a", "b", "d % 5 as p0"})
            .markDistinct({"a", "b"}, {"m0"})
            .markDistinct({"a", "p0"}, {"m1"})
            .singleAggregation(
                {"a"},
                {"array_agg(b ORDER BY b) filter (where m0)",
                 "array_agg(p0 ORDER BY p0) filter (where m1)",
                 "array_agg(b ORDER BY b)"})
            .shuffle()
            .build());
  }

  {
    // Global aggregation with DISTINCT + ORDER BY via MarkDistinct.
    const std::string query =
        "SELECT array_agg(DISTINCT b ORDER BY b), array_agg(DISTINCT d % 5 ORDER BY d % 5) "
        "FROM t";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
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
  }

  {
    // Ordered aggregate beside a DISTINCT aggregate.
    const std::string query =
        "SELECT a, count(DISTINCT b), array_agg(c ORDER BY c) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "array_agg(c ORDER BY c)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "array_agg(c ORDER BY c)"})
            .gather()
            .build());
  }
}

// Literal arguments are not MarkDistinct keys. A DISTINCT aggregate whose
// column arguments are all grouping keys stays DISTINCT, so the aggregation
// runs as one step and each group is brought together first.
TEST_F(DistinctAggregationTest, markDistinctLiterals) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  {
    // Literal in args alongside different DISTINCT column sets.
    // The literal should not be included as MarkDistinct keys.
    const std::string query =
        "SELECT a, count(DISTINCT b), max_by(DISTINCT d, 1) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0"})
            .distributedMarkDistinct({"a", "d"}, {"m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "max_by(d, 1) filter (where m1)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT aggregate whose column args are all grouping keys plus a
    // literal.
    const std::string query =
        "SELECT a, count(DISTINCT b), max_by(DISTINCT a, 1) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "max_by(DISTINCT a, 1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "max_by(DISTINCT a, 1)"})
            .shuffle()
            .build());
  }

  {
    // DISTINCT aggregate with all-literal args alongside DISTINCT aggregate
    // with column args.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT 1) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .shuffle()
            .build());
  }

  {
    // all-literal DISTINCT with FILTER + column DISTINCT → one MarkDistinct
    // only for column DISTINCT.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT 1) FILTER (WHERE d > 0) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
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
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .project({"a", "b", "d > 0 as p0"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)",
                 "count(DISTINCT 1) filter (where p0)"})
            .shuffle()
            .build());
  }
}

// A key set that contains the previous key set reuses its placement, with no
// exchange between the two MarkDistincts.
TEST_F(DistinctAggregationTest, multipleMarkDistinctWithNoShuffleInBetween) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  const std::string query =
      "SELECT a, count(DISTINCT b), covar_pop(DISTINCT b, c) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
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
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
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
}

// Each FILTER on a key set gets a marker of its own.
TEST_F(DistinctAggregationTest, markDistinctFilterDifferentArgSets) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d", "e"},
          {BIGINT(), DOUBLE(), BIGINT(), BOOLEAN(), BOOLEAN()}));

  {
    // same key set, different filters → one MarkDistinct.
    const std::string query =
        "SELECT a, count(DISTINCT b) FILTER (WHERE d), count(DISTINCT b) FILTER (WHERE e) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1", "m2"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(b) filter (where m2)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1", "m2"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(b) filter (where m2)"})
            .shuffle()
            .build());
  }

  {
    // different key sets → separate MarkDistincts.
    const std::string query =
        "SELECT a, count(DISTINCT b) FILTER (WHERE d), count(DISTINCT c) FILTER (WHERE e) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .markDistinct({"a", "c"}, {"m2", "m3"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(c) filter (where m3)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedMarkDistinct({"a", "c"}, {"m2", "m3"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "count(c) filter (where m3)"})
            .shuffle()
            .build());
  }
}

// A FILTER on a global DISTINCT aggregate gets its own marker.
TEST_F(DistinctAggregationTest, markDistinctFilterGlobalAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BOOLEAN()}));

  const std::string query = "SELECT count(DISTINCT a) FILTER (WHERE b) FROM t";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a"}, {"m0", "m1"})
          .singleAggregation({}, {"count(a) filter (where m1)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedMarkDistinct({"a"}, {"m0", "m1"})
          .distributedAggregation({}, {"count(a) filter (where m1)"})
          .build());
}

// Aggregates with the same key set and FILTER share a marker, and an unfiltered
// one reads the no-mask marker.
TEST_F(DistinctAggregationTest, markDistinctFilterSharedMarkers) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), BOOLEAN()}));

  {
    // same args + same filter → shared marker.
    const std::string query =
        "SELECT a, count(DISTINCT b) FILTER (WHERE c), sum(DISTINCT b) FILTER (WHERE c) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m1)", "sum(b) filter (where m1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m1)", "sum(b) filter (where m1)"})
            .shuffle()
            .build());
  }

  {
    // filtered + unfiltered same args → use no-mask marker.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT b) FILTER (WHERE c) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0", "m1"})
            .singleAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(b) filter (where m1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedMarkDistinct({"a", "b"}, {"m0", "m1"})
            .distributedAggregation(
                {"a"},
                {"count(b) filter (where m0)", "count(b) filter (where m1)"})
            .shuffle()
            .build());
  }
}

// An ordered DISTINCT aggregate with a FILTER runs as one step, so each group
// is brought together and marked there.
TEST_F(DistinctAggregationTest, markDistinctFilterOrderBy) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), BOOLEAN()}));

  const std::string query =
      "SELECT a, array_agg(DISTINCT b ORDER BY b) FILTER (WHERE c) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "b"}, {"m0", "m1"})
          .singleAggregation(
              {"a"}, {"array_agg(b ORDER BY b) filter (where m1)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .shuffle({"a"})
          .localPartition({"a"})
          .markDistinct({"a", "b"}, {"m0", "m1"})
          .singleAggregation(
              {"a"}, {"array_agg(b ORDER BY b) filter (where m1)"})
          .shuffle()
          .build());
}

// A non-DISTINCT aggregate keeps its own FILTER.
TEST_F(DistinctAggregationTest, markDistinctFilterMixedDistinctAndNonDistinct) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d", "e"},
          {BIGINT(), DOUBLE(), BIGINT(), BOOLEAN(), BOOLEAN()}));

  const std::string query =
      "SELECT a, sum(b) FILTER (WHERE e), count(DISTINCT c) FILTER (WHERE d) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .markDistinct({"a", "c"}, {"m0", "m1"})
          .singleAggregation(
              {"a"}, {"sum(b) filter (where e)", "count(c) filter (where m1)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedMarkDistinct({"a", "c"}, {"m0", "m1"})
          .distributedAggregation(
              {"a"}, {"sum(b) filter (where e)", "count(c) filter (where m1)"})
          .shuffle()
          .build());
}

TEST_F(DistinctAggregationTest, markDistinctFilterRedundantKeys) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BOOLEAN()}));

  // Distinct args equal grouping keys: aggregation's GROUP BY already
  // partitions on those columns, so DISTINCT is kept on the aggregate and no
  // MarkDistinct is added.
  const std::string query =
      "SELECT a, count(DISTINCT a) FILTER (WHERE b) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .singleAggregation({"a"}, {"count(DISTINCT a) filter (where b)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedSingleAggregation(
              {"a"}, {"count(DISTINCT a) filter (where b)"})
          .shuffle()
          .build());
}

TEST_F(DistinctAggregationTest, markDistinctFilterExpressionCondition) {
  testConnector_->addTable(
      "t",
      ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BOOLEAN()}));

  // Two filters on the same distinct key set: one boolean column, one
  // expression. Verifies expression filters are materialized into a Project
  // before MarkDistinct and that both kinds fold into one MarkDistinct.
  const std::string query =
      "SELECT a, count(DISTINCT b) FILTER (WHERE d), count(DISTINCT b) FILTER (WHERE c > 0.0) "
      "FROM t "
      "GROUP BY a";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project({"a", "b", "d", "c > 0.0"})
          .markDistinct({"a", "b"}, {"m0", "m1", "m2"})
          .singleAggregation(
              {"a"},
              {"count(b) filter (where m1)", "count(b) filter (where m2)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .project({"a", "b", "d", "c > 0.0"})
          .distributedMarkDistinct({"a", "b"}, {"m0", "m1", "m2"})
          .distributedAggregation(
              {"a"},
              {"count(b) filter (where m1)", "count(b) filter (where m2)"})
          .shuffle()
          .build());
}

// An all-literal DISTINCT aggregate stays DISTINCT, so the aggregation runs as
// one step and each group is brought together first.
TEST_F(
    DistinctAggregationTest,
    markDistinctAllLiteralDistinctMixColumnDistinct) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c", "d"}, {BIGINT(), DOUBLE(), DOUBLE(), BIGINT()}));

  {
    // Global aggregation mixing column DISTINCT and all-literal DISTINCT.
    const std::string query =
        "SELECT count(DISTINCT b), count(DISTINCT 1) "
        "FROM t";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"b"}, {"m0"})
            .singleAggregation(
                {}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .gather()
            .localPartition({"b"})
            .markDistinct({"b"}, {"m0"})
            .localGather()
            .singleAggregation(
                {}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
  }

  {
    // Grouped aggregation mixing column DISTINCT and all-literal DISTINCT.
    const std::string query =
        "SELECT a, count(DISTINCT b), count(DISTINCT 1) "
        "FROM t "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const auto logicalPlan = parseSelect(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b"}, {"m0"})
            .singleAggregation(
                {"a"}, {"count(b) filter (where m0)", "count(DISTINCT 1)"})
            .shuffle()
            .build());
  }
}

// ROLLUP with a DISTINCT aggregate, publishing the raw group-id column.
TEST_F(DistinctAggregationTest, groupingSetsDistinctToGroupBy) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .rollup({"a"}, {"count(DISTINCT b) as cnt"}, "gid")
                         .build();

  // On one node, a single aggregation computes DISTINCT natively.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .groupId({{"a"}, {}}, {"b"}, "gid")
          .singleAggregation({"a", "gid"}, {"count(DISTINCT b) as cnt"})
          .project({"a", "cnt", "gid"})
          .build());

  // Distributed, the group id is a plain key of the inner deduplication, and
  // only the outer aggregation emits the global set's row.
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .groupId({{"a"}, {}}, {"b"}, "gid")
          .distributedAggregation({"a", "gid", "b"}, {})
          .distributedAggregation({"a", "gid"}, {"count(b) as cnt"})
          .project({"a", "cnt", "gid"})
          .gather()
          .build());
}

TEST_F(DistinctAggregationTest, groupingSetsDistinctToMarkDistinct) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  const std::string query =
      "SELECT a, count(DISTINCT b) AS a0, sum(DISTINCT c) AS a1 "
      "FROM t GROUP BY ROLLUP(a)";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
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

  // Each MarkDistinct follows a shuffle on its keys, and the masked
  // aggregation splits with the global set.
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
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

// DISTINCT aggregate combined with ORDER BY and grouping sets without a global
// set. ORDER BY forces the result-producing aggregation to single-step.
TEST_F(DistinctAggregationTest, groupingSetsDistinctWithOrderBy) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {{"a"}, {"b"}}, {"array_agg(DISTINCT c ORDER BY c) as a0"}, "gid")
          .build();

  // On one node, MarkDistinct deduplicates for the ordered aggregate.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .groupId({{"a"}, {"b"}}, {"c"}, "gid")
          .markDistinct({"a", "b", "gid", "c"}, {"m0"})
          .singleAggregation(
              {"a", "b", "gid"},
              {"array_agg(c ORDER BY c) filter (where m0) as a0"})
          .project({"a", "b", "a0", "gid"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .groupId({{"a"}, {"b"}}, {"c"}, "gid")
          .distributedAggregation({"a", "b", "gid", "c"}, {})
          .distributedSingleAggregation(
              {"a", "b", "gid"}, {"array_agg(c ORDER BY c) as a0"})
          .project({"a", "b", "a0", "gid"})
          .gather()
          .build());
}

} // namespace
} // namespace facebook::axiom::optimizer

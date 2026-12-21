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

#include <fmt/core.h>
#include <gtest/gtest.h>
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class AggregationTest : public test::QueryTestBase {};

TEST_F(AggregationTest, dedupGroupingKeysAndAggregates) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {BIGINT(), BIGINT(), DOUBLE()}));

  {
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("numbers")
                           .project({"a + b as x", "a + b as y", "c"})
                           .aggregate({"x", "y"}, {"count(1)", "count(1)"})
                           .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("numbers")
                       .project({"a + b"})
                       .singleAggregation({"x"}, {"count(1)"})
                       .project({"x", "x", "count", "count"})
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_F(AggregationTest, constantGroupingKeys) {
  testConnector_->addTable("cg_t", ROW({"a", "b"}, BIGINT()));

  {
    SCOPED_TRACE("Variable and constant grouping keys");
    const auto logicalPlan = parseSelect(
        "SELECT a, b, label, count(*) AS c "
        "FROM (SELECT a, b, 'foo' AS label FROM cg_t) "
        "GROUP BY 1, 2, 3");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("cg_t")
            .singleAggregation({"a", "b"}, {"count(*) as c"})
            .project({"a", "b", R"('foo' as label)", "c"})
            .build());
  }

  {
    SCOPED_TRACE("Only constant grouping keys");
    const auto logicalPlan = parseSelect(
        "SELECT 'foo' AS x, 'bar' AS y, count(*) AS c FROM cg_t GROUP BY 1, 2");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("cg_t")
            .project({R"('foo' as x)"})
            .singleAggregation({"x"}, {"count(*) as c"})
            .project({R"('foo' as x)", R"('bar' as y)", "c"})
            .build());
  }

  {
    SCOPED_TRACE("Filtered grouping key referenced above aggregation");
    const auto logicalPlan = parseSelect(
        "SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END AS x "
        "FROM cg_t WHERE a = 1 GROUP BY a");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("cg_t", ROW("a", BIGINT()))
            .filter("a = 1")
            .project({"1 as a"})
            .singleAggregation({"a"}, {})
            .project({"10"})
            .build());
  }

  {
    SCOPED_TRACE("Every grouping set contains filtered key");
    const auto logicalPlan = parseSelect(
        "SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END AS x "
        "FROM cg_t WHERE a = 1 "
        "GROUP BY GROUPING SETS ((a, b), (a))");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("cg_t")
            .filter("a = 1")
            .project({"b", "1 as fixed_a"})
            .groupId({{"fixed_a", "b"}, {"fixed_a"}}, {}, "group_id")
            .singleAggregation({"b", "group_id"}, {})
            .project({"10"})
            .build());
  }

  {
    SCOPED_TRACE("Grouping set omits filtered key");
    const auto logicalPlan = parseSelect(
        "SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END AS x "
        "FROM cg_t WHERE a = 1 GROUP BY GROUPING SETS ((a), ())");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("cg_t", ROW("a", BIGINT()))
            .filter("a = 1")
            .project({"1 as fixed_a"})
            .groupId({{"fixed_a"}, {}}, {}, "group_id")
            .singleAggregation({"fixed_a", "group_id"}, {})
            .project({"if(fixed_a = 1, 10, 20)"})
            .build());
  }
}

TEST_F(AggregationTest, duplicatesBetweenGroupAndAggregate) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .project({"a + b AS ab1", "a + b AS ab2"})
                         .aggregate({"ab1", "ab2"}, {"count(ab2) AS c1"})
                         .project({"ab1 AS x", "ab2 AS y", "c1 AS z"})
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .project({"plus(a, b)"})
                     .singleAggregation({"ab1"}, {"count(ab1)"})
                     .project({"ab1", "ab1", "c1"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(AggregationTest, dedupMask) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext(), /*enableCoercions=*/true)
                         .tableScan("t")
                         .aggregate(
                             {},
                             {"sum(a) FILTER (WHERE b > 0)",
                              "sum(a) FILTER (WHERE b < 0)",
                              "sum(a) FILTER (WHERE b > 0)"})
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .project({"a", "b > 0 as m1", "b < 0 as m2"})
                     .singleAggregation(
                         {},
                         {
                             "sum(a) FILTER (WHERE m1) as s1",
                             "sum(a) FILTER (WHERE m2) as s2",
                         })
                     .project({"s1", "s2", "s1"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(AggregationTest, constantFilter) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));
  testConnector_->addTable("u", ROW({{"a", BIGINT()}, {"b", BOOLEAN()}}));

  const auto logicalPlan = parseSelect(
      "SELECT t.b, count(v.a) FILTER (WHERE v.b), sum(t.c) FILTER (WHERE v.b IS NULL) "
      "FROM t "
      "LEFT JOIN (SELECT * FROM u WHERE a = 2) v ON t.a = v.a "
      "WHERE t.a = 1 "
      "GROUP BY 1");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .filter("a = 1")
          .singleAggregation({"b"}, {"sum(c) as s"})
          .project({"b", "0", "s"})
          .build());
}

// approx_percentile calls that differ only in the percentile compute one
// sketch, and each call's result is its percentile's element of the array of
// results. Calls with a weight or an accuracy keep them in place.
TEST_F(AggregationTest, combinePercentiles) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  const auto logicalPlan = parseSelect(
      "SELECT a, coalesce(approx_percentile(b, 0.1), 0), "
      "  approx_percentile(b, 0.5), approx_percentile(b, 0.9), "
      "  approx_percentile(c, 0.5), "
      "  approx_percentile(b, c, 0.5), approx_percentile(b, c, 0.9), "
      "  approx_percentile(b, 0.5, 0.01), approx_percentile(b, 0.9, 0.01) "
      "FROM t "
      "GROUP BY 1");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .singleAggregation(
              {"a"},
              {"approx_percentile(b, ARRAY[0.1, 0.5, 0.9]) as p",
               "approx_percentile(c, 0.5) as pc",
               "approx_percentile(b, c, ARRAY[0.5, 0.9]) as pw",
               "approx_percentile(b, ARRAY[0.5, 0.9], 0.01) as pa"})
          .project(
              {"a",
               "coalesce(element_at(p, 1), 0)",
               "element_at(p, 2)",
               "element_at(p, 3)",
               "pc",
               "element_at(pw, 1)",
               "element_at(pw, 2)",
               "element_at(pa, 1)",
               "element_at(pa, 2)"})
          .build());
}

TEST_F(AggregationTest, dedupOrderBy) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext(), /*enableCoercions=*/true)
                         .tableScan("t")
                         .aggregate(
                             {},
                             {"array_agg(a ORDER BY a, a)",
                              "array_agg(b ORDER BY b, a, b, a)",
                              "array_agg(a ORDER BY a + b, a + b DESC, c)",
                              "array_agg(c ORDER BY b * 2, b * 2)"})
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .project({"a", "b", "a + b as p0", "c", "b * 2 as p1"})
                     .singleAggregation(
                         {},
                         {"array_agg(a ORDER BY a)",
                          "array_agg(b ORDER BY b, a)",
                          "array_agg(a ORDER BY p0, c)",
                          "array_agg(c ORDER BY p1)"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(AggregationTest, dedupSameOptions) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan =
      lp::PlanBuilder(makeContext(), /*enableCoercions=*/true)
          .tableScan("t")
          .aggregate(
              {},
              {"array_agg(a ORDER BY a, a, a)",
               "array_agg(a ORDER BY a DESC)",
               "array_agg(a ORDER BY a, a)",
               "array_agg(a ORDER BY a)",
               "sum(a) FILTER (WHERE b > 0)",
               "sum(a) FILTER (WHERE b < 0)",
               "sum(a) FILTER (WHERE b > 0)",
               "array_agg(a ORDER BY a) FILTER (WHERE b > 0)",
               "array_agg(a ORDER BY a DESC) FILTER (WHERE b > 0)",
               "array_agg(a ORDER BY a) FILTER (WHERE b > 0)"})
          .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher =
      matchScan("t")
          .project({"a", "b > 0 as m1", "b < 0 as m2"})
          .singleAggregation(
              {},
              {"array_agg(a ORDER BY a) as agg1",
               "array_agg(a ORDER BY a DESC) as agg2",
               "sum(a) FILTER (WHERE m1) as sum1",
               "sum(a) FILTER (WHERE m2) as sum2",
               "array_agg(a ORDER BY a) FILTER (WHERE m1) as combo1",
               "array_agg(a ORDER BY a DESC) FILTER (WHERE m1) as combo2"})
          .project(
              {"agg1",
               "agg2",
               "agg1",
               "agg1",
               "sum1",
               "sum2",
               "sum1",
               "combo1",
               "combo2",
               "combo1"})
          .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Verifies that aggregation with ORDER BY keys always uses single-step
// aggregation, even in distributed mode where partial+final would normally
// be used. This is required because partial aggregation cannot preserve
// global ordering across workers.
TEST_F(AggregationTest, orderBy) {
  auto schema = ROW({"k", "v1", "v2"}, {BIGINT(), BIGINT(), DOUBLE()});
  testConnector_->addTable("t", schema);
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  // 10 rows with only 2 distinct group_key values (0 and 1). Adding data to the
  // test table is necessary to trigger split aggregation steps by default.
  constexpr int kNumRows = 10;
  auto rowVector = makeRowVector({
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row % 2; }),
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row; }),
      makeFlatVector<double>(kNumRows, [](auto row) { return row * 1.5; }),
  });
  testConnector_->appendData("t", rowVector);

  // Query with ORDER BY in aggregate should use single aggregation step, even
  // if the optimizer option requires always planning partial aggregation.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate({"k"}, {"array_agg(v1 ORDER BY v2)", "sum(v1)"})
          .build();
  for (auto i = 0; i < 2; ++i) {
    optimizerOptions_.alwaysPlanPartialAggregation = (i == 0);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .localPartition({"k"})
            .singleAggregation({"k"}, {"array_agg(v1 ORDER BY v2)", "sum(v1)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedSingleAggregation(
                {"k"}, {"array_agg(v1 ORDER BY v2)", "sum(v1)"})
            .shuffle()
            .build());
  }
  optimizerOptions_.alwaysPlanPartialAggregation =
      OptimizerOptions::kAlwaysPlanPartialAggregationDefault;

  // Query without ORDER BY - should use partial + final aggregation.
  logicalPlan = lp::PlanBuilder(makeContext())
                    .tableScan("t")
                    .aggregate({"k"}, {"sum(v1)"})
                    .build();
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t").localAggregation({"k"}, {"sum(v1)"}).build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedAggregation({"k"}, {"sum(v1)"})
          .shuffle()
          .build());
}

// array_agg keeps every input row, so on its own it runs in a single step.
// Next to sum, it splits into partial and final steps.
TEST_F(AggregationTest, nonReducingAggregates) {
  testConnector_->addTable("t", ROW({"k", "v"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT k, array_agg(v) FROM t GROUP BY k");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .localPartition({"k"})
          .singleAggregation({"k"}, {"array_agg(v)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedSingleAggregation({"k"}, {"array_agg(v)"})
          .shuffle()
          .build());

  logicalPlan = parseSelect("SELECT k, array_agg(v), sum(v) FROM t GROUP BY k");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .localAggregation({"k"}, {"array_agg(v)", "sum(v)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedAggregation({"k"}, {"array_agg(v)", "sum(v)"})
          .shuffle()
          .build());
}

// The exchange below a single-step aggregation carries only the columns the
// aggregation reads.
TEST_F(AggregationTest, singleStepShuffleColumns) {
  testConnector_->addTable(
      "t",
      ROW(
          {{"k", BIGINT()},
           {"m", MAP(BIGINT(), BIGINT())},
           {"items", ARRAY(BIGINT())}}));

  const auto scan = [&]() {
    return matchScan("t")
        .aliases({"k", "m", "items"})
        .unnest({"k", "m"}, {"items"}, "n")
        .filter("m[n] > 0");
  };

  {
    SCOPED_TRACE("grouping key");
    const auto logicalPlan = parseSelect(
        "SELECT k, array_agg(e) "
        "FROM t CROSS JOIN UNNEST(items) WITH ORDINALITY AS u(e, n) "
        "WHERE m[n] > 0 "
        "GROUP BY k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        scan()
            .localPartition({"k"})
            .singleAggregation({"k"}, {"array_agg(e)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        scan()
            .project({"k", "e"})
            .distributedSingleAggregation({"k"}, {"array_agg(e)"})
            .shuffle()
            .build());
  }

  {
    SCOPED_TRACE("ordering key");
    const auto logicalPlan = parseSelect(
        "SELECT k, array_agg(e ORDER BY n) "
        "FROM t CROSS JOIN UNNEST(items) WITH ORDINALITY AS u(e, n) "
        "WHERE m[n] > 0 "
        "GROUP BY k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        scan()
            .localPartition({"k"})
            .singleAggregation({"k"}, {"array_agg(e ORDER BY n)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        scan()
            .project({"k", "e", "n"})
            .distributedSingleAggregation({"k"}, {"array_agg(e ORDER BY n)"})
            .shuffle()
            .build());
  }
}

// Verifies plan construction succeeds when partial-aggregation
// `maxCardinality` greatly exceeds `inputBeforePartial`. Guards the
// `expectedNumDistincts` invariant `result <= min(numRows, numDistinct)`.
TEST_F(AggregationTest, fanoutPrecisionRegression) {
  // Stats sized to push `maxCardinality` far above `inputBeforePartial`:
  // the selective filter narrows `inputBeforePartial` to ~10 and scales each
  // post-filter per-key NDV to ~10, so with 11 keys the saturating-product
  // `maxGroups` reaches ~5e10.
  constexpr int64_t kHugeStat = 100'000'000'000LL;
  constexpr int kNumKeys = 11;

  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (int i = 0; i < kNumKeys; ++i) {
    keys.push_back(fmt::format("k{}", i));
  }

  std::unordered_map<std::string, connector::ColumnStatistics> colStats;
  colStats[keys[0]] = {
      .min = velox::Variant{int64_t{1}},
      .max = velox::Variant{kHugeStat},
      .numDistinct = kHugeStat};
  for (int i = 1; i < kNumKeys; ++i) {
    colStats[keys[i]] = {.numDistinct = kHugeStat};
  }

  testConnector_->addTable("t", ROW(folly::copy(keys), BIGINT()))
      ->setStats(kHugeStat, colStats);

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .filter(fmt::format("{} > 99999999990", keys[0]))
                         .aggregate(keys, {"count(1)"})
                         .build();

  optimizerOptions_.alwaysPlanPartialAggregation = true;
  const auto filter = fmt::format("{} > 99999999990", keys[0]);
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .filter(filter)
          .localAggregation(keys, {"count(1)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .filter(filter)
          .distributedAggregation(keys, {"count(1)"})
          .shuffle()
          .build());
}

// Two nested aggregations shuffle once:
// - an aggregation on a superset of its input's partition keys moves no rows;
// - an aggregation whose consumer groups on a subset of its grouping keys
//   partitions its input on that subset, so the consumer moves no rows.
TEST_F(AggregationTest, partitionSubset) {
  testConnector_->addTable("t", ROW({"a", "b", "c", "v"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));
  SCOPE_EXIT {
    testConnector_->dropTablesIfExists({"t", "u", "w"});
  };

  {
    SCOPED_TRACE(
        "partitionKeys is a subset of groupingKeys, no shuffle needed");
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("t")
                           .aggregate({"a", "b"}, {})
                           .with({"a + b as d"})
                           .aggregate({"a", "b", "d"}, {"count(1)"})
                           .build();
    // The projection preserves partitioning on [a, b], which also co-locates
    // the second aggregation's groups on [a, b, d].
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .localAggregation({"a", "b"}, {})
            .project({"a", "b", "a + b as d"})
            .streamingAggregation({"a", "b", "d"}, {"count(1)"})
            .build());
    auto matcher = matchScan("t")
                       .partialAggregation({"a", "b"}, {})
                       .shuffle({"a", "b"})
                       .localPartition({"a", "b"})
                       .finalAggregation({"a", "b"}, {})
                       .project({"a", "b", "a + b as d"})
                       .streamingAggregation({"a", "b", "d"}, {"count(1)"})
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(logicalPlan), matcher);
  }

  {
    const std::string query =
        "SELECT a, b, count(*) "
        "FROM (SELECT DISTINCT a, b, c FROM t) "
        "GROUP BY a, b";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("t")
            .partialAggregation({"a", "b", "c"}, {})
            .localPartition({"a", "b"})
            .finalAggregation({"a", "b", "c"}, {})
            .singleAggregation({"a", "b"}, {"count(*) as count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("t")
            .partialAggregation({"a", "b", "c"}, {})
            .shuffle({"a", "b"})
            .localPartition({"a", "b"})
            .finalAggregation({"a", "b", "c"}, {})
            .singleAggregation({"a", "b"}, {"count(*) as count"})
            .gather()
            .build());
  }

  {
    const std::string query =
        "SELECT m, count(*) "
        "FROM (SELECT DISTINCT a, b % 30 AS m FROM t) "
        "GROUP BY m";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("t")
            .project({"a", "b % 30 as m"})
            .partialAggregation({"a", "m"}, {})
            .localPartition({"m"})
            .finalAggregation({"a", "m"}, {})
            .singleAggregation({"m"}, {"count(*) as count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("t")
            .project({"a", "b % 30 as m"})
            .partialAggregation({"a", "m"}, {})
            .shuffle({"m"})
            .localPartition({"m"})
            .finalAggregation({"a", "m"}, {})
            .singleAggregation({"m"}, {"count(*) as count"})
            .gather()
            .build());
  }

  {
    // An ordered aggregate runs in one step after its shuffle.
    const std::string query =
        "SELECT a, count(l) "
        "FROM (SELECT a, b, array_agg(c ORDER BY c) AS l FROM t GROUP BY a, b) "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("t")
            .localPartition({"a"})
            .singleAggregation({"a", "b"}, {"array_agg(c ORDER BY c) as l"})
            .singleAggregation({"a"}, {"count(l) as count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .singleAggregation({"a", "b"}, {"array_agg(c ORDER BY c) as l"})
            .singleAggregation({"a"}, {"count(l) as count"})
            .gather()
            .build());
  }

  {
    // Few groups: the DISTINCT aggregate deduplicates its argument in an
    // aggregation of its own before it counts.
    testConnector_->addTable("w", ROW({"a", "b", "c", "d"}, BIGINT()))
        ->setStats(
            1'000'000,
            {{"a", {.numDistinct = 2}},
             {"b", {.numDistinct = 2}},
             {"c", {.numDistinct = 100'000}},
             {"d", {.numDistinct = 100'000}}});
    const std::string query =
        "SELECT a, sum(n) "
        "FROM (SELECT a, b, count(DISTINCT c) AS n FROM w GROUP BY a, b) "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("w")
            .localPartition({"a"})
            .singleAggregation({"a", "b"}, {"count(DISTINCT c) as n"})
            .singleAggregation({"a"}, {"sum(n)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("w")
            .partialAggregation({"a", "b", "c"}, {})
            .shuffle({"a"})
            .localPartition({"a"})
            .finalAggregation({"a", "b", "c"}, {})
            .singleAggregation({"a", "b"}, {"count(c) as n"})
            .singleAggregation({"a"}, {"sum(n)"})
            .gather()
            .build());
  }

  {
    // Few groups, two DISTINCT arguments: each gets a MarkDistinct.
    const std::string query =
        "SELECT a, sum(n), sum(m) "
        "FROM ("
        "  SELECT a, b, count(DISTINCT c) AS n, count(DISTINCT d) AS m "
        "  FROM w "
        "  GROUP BY a, b"
        ") "
        "GROUP BY a";
    SCOPED_TRACE(query);
    const std::vector<std::string> masked = {
        "count(c) filter (where m0) as n", "count(d) filter (where m1) as m"};
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("w")
            .localPartition({"a"})
            .markDistinct({"a", "b", "c"}, {"m0"})
            .markDistinct({"a", "b", "d"}, {"m1"})
            .singleAggregation({"a", "b"}, masked)
            .singleAggregation({"a"}, {"sum(n)", "sum(m)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("w")
            .shuffle({"a"})
            .localPartition({"a"})
            .markDistinct({"a", "b", "c"}, {"m0"})
            .markDistinct({"a", "b", "d"}, {"m1"})
            .singleAggregation({"a", "b"}, masked)
            .singleAggregation({"a"}, {"sum(n)", "sum(m)"})
            .gather()
            .build());
  }

  {
    // The aggregation below the GROUP BY reads a UNION of two inputs.
    const std::string query =
        "SELECT a, count(*) "
        "FROM (SELECT a, b FROM t UNION SELECT x, y FROM u) "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query), /*numDrivers=*/4),
        matchScan("t")
            .localPartition(matchScan("u").project({"x", "y"}))
            .partialAggregation({"a", "b"}, {})
            .localPartition({"a"})
            .finalAggregation({"a", "b"}, {})
            .singleAggregation({"a"}, {"count(*) as count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(parseSelect(query)).plan,
        matchScan("t")
            .localPartition(matchScan("u").project({"x", "y"}))
            .partialAggregation({"a", "b"}, {})
            .shuffle({"a"})
            .localPartition({"a"})
            .finalAggregation({"a", "b"}, {})
            .singleAggregation({"a"}, {"count(*) as count"})
            .gather()
            .build());
  }
}

TEST_F(AggregationTest, rightSemiJoinPartitioning) {
  testConnector_->addTable("t", ROW("a", BIGINT()))
      ->setStats(100, {{"a", {.numDistinct = 100}}});
  testConnector_->addTable("u", ROW("b", BIGINT()))
      ->setStats(10'000, {{"b", {.numDistinct = 10'000}}});

  const auto logicalPlan = parseSelect(
      "SELECT a, count(*) "
      "FROM t "
      "WHERE EXISTS (SELECT 1 FROM u WHERE b = a) "
      "GROUP BY a");

  // EXISTS lowers to a right semi filter that preserves its right input's
  // partitioning, so the aggregation requires no remote shuffle.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("u")
          .hashJoinRightSemiFilter(
              matchScan("t"),
              {.keys = {{"b = a"}}, .outputColumnNames = {{"a"}}})
          .localAggregation({"a"}, {"count(*) as count"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("u")
          .partialAggregation({"b"}, {})
          .shuffle({"b"})
          .hashJoinRightSemiFilter(
              matchScan("t").shuffle({"a"}),
              {.keys = {{"b = a"}}, .outputColumnNames = {{"a"}}})
          .localAggregation({"a"}, {"count(*) as count"})
          .gather()
          .build());
}

// A GROUP BY over a join of inputs that fit on one task runs on the task that
// runs the join, with no exchange between the join and the aggregation.
TEST_F(AggregationTest, groupByOverGatheredJoin) {
  testConnector_->addTable("t", ROW("a", VARCHAR()))
      ->setStats(1'000, {{"a", {.numDistinct = 9}}});

  const std::string query =
      "SELECT x, count(a) "
      "FROM (VALUES '1', '2', '3', '4', '5', '6', '7', '8', '9') AS s(x) "
      "LEFT JOIN t ON x = a "
      "GROUP BY x";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("t")
          .filter()
          .hashJoinRight(matchValues(), {.keys = {{"a = expr"}}})
          .localAggregation({"expr"}, {"count(a) as count"})
          .project()
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .filter()
          .gather()
          .hashJoinRight(matchValues(), {.keys = {{"a = expr"}}})
          .localAggregation({"expr"}, {"count(a) as count"})
          .project()
          .build());
}

TEST_F(AggregationTest, reversedAntiJoinPartitioning) {
  testConnector_->addTable("t", ROW("a", BIGINT()))
      ->setStats(100, {{"a", {.numDistinct = 100}}});
  testConnector_->addTable("u", ROW("b", BIGINT()))
      ->setStats(10'000, {{"b", {.numDistinct = 10'000}}});

  {
    SCOPED_TRACE("NOT EXISTS");
    const auto logicalPlan = parseSelect(
        "SELECT a, count(*) "
        "FROM t "
        "WHERE NOT EXISTS (SELECT 1 FROM u WHERE b = a) "
        "GROUP BY a");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("u")
            .hashJoinRightSemiProject(
                matchScan("t"), {.nullAware = false, .keys = {{"b = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .localAggregation({"a"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("u")
            .partialAggregation({"b"}, {})
            .shuffle({"b"})
            .hashJoinRightSemiProject(
                matchScan("t").shuffle({"a"}),
                {.nullAware = false, .keys = {{"b = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .localAggregation({"a"}, {"count(*) as count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("NOT IN");
    const auto logicalPlan = parseSelect(
        "SELECT a, count(*) "
        "FROM t "
        "WHERE a NOT IN (SELECT b FROM u) "
        "GROUP BY a");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("u")
            .hashJoinRightSemiProject(
                matchScan("t"), {.nullAware = true, .keys = {{"b = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .localAggregation({"a"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("u")
            .partialAggregation({"b"}, {})
            .shuffle({"b"}, /*replicateNullsAndAny=*/true)
            .hashJoinRightSemiProject(
                matchScan("t").shuffle({"a"}),
                {.nullAware = true, .keys = {{"b = a"}}})
            .aliases({"a", "matched"})
            .filter("not(matched)")
            .project({"a"})
            .localAggregation({"a"}, {"count(*) as count"})
            .gather()
            .build());
  }
}

TEST_F(AggregationTest, rightJoinPartitioning) {
  testConnector_->addTable("t", ROW("a", BIGINT()))
      ->setStats(10'000, {{"a", {.numDistinct = 10'000}}});
  testConnector_->addTable("u", ROW({"b", "b2"}, BIGINT()))
      ->setStats(
          100, {{"b", {.numDistinct = 100}}, {"b2", {.numDistinct = 100}}});

  {
    SCOPED_TRACE("grouping on the preserved join key");
    const auto logicalPlan = parseSelect(
        "SELECT b, count(*) "
        "FROM t RIGHT JOIN u ON a = b "
        "GROUP BY b");

    // The aggregation reuses the right join's partitioning on its preserved
    // right key.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinRight(
                matchScan("u"),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"b"}}})
            .localAggregation({"b"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinRight(
                matchScan("u").shuffle({"b"}),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"b"}}})
            .localAggregation({"b"}, {"count(*) as count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("join key dropped from the output");
    const auto logicalPlan = parseSelect(
        "SELECT b2, count(*) "
        "FROM t RIGHT JOIN u ON a = b "
        "GROUP BY b2");

    // The join key does not reach the output, so the join reports no key
    // partitioning and the aggregation shuffles on the grouping key.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinRight(
                matchScan("u"),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"b2"}}})
            .localAggregation({"b2"}, {"count(*) as count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinRight(
                matchScan("u").shuffle({"b"}),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"b2"}}})
            .partialAggregation({"b2"}, {"count(*) as count"})
            .shuffle({"b2"})
            .localPartition({"b2"})
            .finalAggregation({"b2"}, {"count(count) as count"})
            .gather()
            .build());
  }
}

// An inner join makes its keys equal, so grouping on either key reuses the
// join's partitioning.
TEST_F(AggregationTest, innerJoinPartitioning) {
  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW("b", BIGINT()));
  optimizerOptions_.broadcastSizeLimit = 0;

  // Grouping on either key while counting the left key: both read the left
  // key, which is all the join outputs.
  for (const std::string key : {"a", "b"}) {
    const auto sql = fmt::format(
        "SELECT {}, count(a) FROM t JOIN u ON a = b GROUP BY 1", key);
    SCOPED_TRACE(sql);
    const auto logicalPlan = parseSelect(sql);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinInner(
                matchScan("u"),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"a"}}})
            .localAggregation({"a"}, {"count(a) as count"})
            .projectIf(key == "b", {"a as b", "count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinInner(
                matchScan("u").shuffle({"b"}),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"a"}}})
            .localAggregation({"a"}, {"count(a) as count"})
            .projectIf(key == "b", {"a as b", "count"})
            .gather()
            .build());
  }

  {
    // Equal grouping keys are grouped once.
    const auto logicalPlan = parseSelect(
        "SELECT a, b, count(*) FROM t JOIN u ON a = b GROUP BY 1, 2");

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinInner(
                matchScan("u"),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"a"}}})
            .localAggregation({"a"}, {"count(*) as count"})
            .project({"a", "a as b", "count"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"a"})
            .hashJoinInner(
                matchScan("u").shuffle({"b"}),
                {.keys = {{"a = b"}}, .outputColumnNames = {{"a"}}})
            .localAggregation({"a"}, {"count(*) as count"})
            .project({"a", "a as b", "count"})
            .gather()
            .build());
  }
}

// A join keeps each row of a side it preserves and does not replicate on that
// row's task, so a key unique on that side keeps its groups on one task even
// where the join repeats its rows, and grouping on it needs no shuffle. A
// padded side's key does not, and neither does a key after a later shuffle.
TEST_F(AggregationTest, joinColocation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));
  testConnector_->addTable("w", ROW({"e", "f"}, BIGINT()));
  testConnector_->addTable("small", ROW({"a", "b"}, BIGINT()))
      ->setStats(10, {{"a", {.numDistinct = 10}}, {"b", {.numDistinct = 10}}});
  testConnector_->addTable("large", ROW({"c", "d"}, BIGINT()))
      ->setStats(
          1'000'000,
          {{"c", {.numDistinct = 1'000'000}}, {"d", {.numDistinct = 10}}});
  optimizerOptions_.broadcastSizeLimit = 0;

  // The key 'a' of the aggregated side, before the join.
  const auto matchKeyed = [&]() {
    return matchScan("t")
        .partialAggregation({"a"}, {"max(b) as v"})
        .shuffle({"a"})
        .localPartition({"a"})
        .finalAggregation({"a"}, {"max(v) as v"})
        .shuffle({"v"});
  };

  // Grouping on a key whose rows sit on several tasks shuffles.
  const auto matchShuffledGroups = [&](auto joined, std::string_view key) {
    return joined.partialAggregation({std::string(key)}, {"count(*) as count"})
        .shuffle({std::string(key)})
        .localPartition({std::string(key)})
        .finalAggregation({std::string(key)}, {"count(count) as count"});
  };

  {
    SCOPED_TRACE("INNER");
    auto logicalPlan = parseSelect(
        "SELECT x.k, count(*) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "JOIN u ON x.v = u.d "
        "GROUP BY x.k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(matchScan("u"), {.keys = {{"v = d"}}})
            .streamingAggregation({"a"}, {"count(*) as count"})
            .project({"a as k", "count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchKeyed()
            .hashJoinInner(matchScan("u").shuffle({"d"}), {.keys = {{"v = d"}}})
            .streamingAggregation({"a"}, {"count(*) as count"})
            .project({"a as k", "count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("INNER, both sides keyed");
    auto logicalPlan = parseSelect(
        "SELECT y.m, count(*) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "JOIN (SELECT c AS m, max(d) AS w FROM u GROUP BY c) y "
        "ON x.v = y.w "
        "GROUP BY y.m");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(
                matchScan("u").singleAggregation({"c"}, {"max(d) as w"}),
                {.keys = {{"v = w"}}})
            .singleAggregation({"c"}, {"count(*) as count"})
            .project({"c as m", "count"})
            .build());
    // The join reads only v from x, so x's shuffle drops its grouping key.
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .partialAggregation({"a"}, {"max(b) as v"})
            .shuffle({"a"})
            .localPartition({"a"})
            .finalAggregation({"a"}, {"max(v) as v"})
            .project({"v"})
            .shuffle({"v"})
            .hashJoinInner(
                matchScan("u")
                    .partialAggregation({"c"}, {"max(d) as w"})
                    .shuffle({"c"})
                    .localPartition({"c"})
                    .finalAggregation({"c"}, {"max(w) as w"})
                    .shuffle({"w"}),
                {.keys = {{"v = w"}}})
            .localAggregation({"c"}, {"count(*) as count"})
            .project({"c as m", "count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("RIGHT");
    auto logicalPlan = parseSelect(
        "SELECT x.k, count(*) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "RIGHT JOIN u ON x.v = u.d "
        "GROUP BY x.k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoin(
                matchScan("u"), core::JoinType::kRight, {.keys = {{"v = d"}}})
            .singleAggregation({"a"}, {"count(*) as count"})
            .project({"a as k", "count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchShuffledGroups(
            matchKeyed().hashJoin(
                matchScan("u").shuffle({"d"}),
                core::JoinType::kRight,
                {.keys = {{"v = d"}}}),
            "a")
            .project({"a as k", "count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("LEFT, keyed build side");
    auto logicalPlan = parseSelect(
        "SELECT y.m, count(*) "
        "FROM u "
        "LEFT JOIN (SELECT a AS m, max(b) AS w FROM t GROUP BY a) y "
        "ON u.d = y.w "
        "GROUP BY y.m");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("u")
            .hashJoin(
                matchScan("t").singleAggregation({"a"}, {"max(b) as w"}),
                core::JoinType::kLeft,
                {.keys = {{"d = w"}}})
            .singleAggregation({"a"}, {"count(*) as count"})
            .project({"a as m", "count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchShuffledGroups(
            matchScan("u").shuffle({"d"}).hashJoin(
                matchScan("t")
                    .partialAggregation({"a"}, {"max(b) as w"})
                    .shuffle({"a"})
                    .localPartition({"a"})
                    .finalAggregation({"a"}, {"max(w) as w"})
                    .shuffle({"w"}),
                core::JoinType::kLeft,
                {.keys = {{"d = w"}}}),
            "a")
            .project({"a as m", "count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("a shuffle in between");
    auto logicalPlan = parseSelect(
        "SELECT x.k, count(*) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "JOIN u ON x.v = u.d "
        "JOIN w ON u.c = w.e "
        "GROUP BY x.k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(matchScan("u"), {.keys = {{"v = d"}}})
            .hashJoinInner(matchScan("w"), {.keys = {{"c = e"}}})
            .streamingAggregation({"a"}, {"count(*) as count"})
            .project({"a as k", "count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchShuffledGroups(
            matchKeyed()
                .hashJoinInner(
                    matchScan("u").shuffle({"d"}), {.keys = {{"v = d"}}})
                .shuffle({"c"})
                .hashJoinInner(
                    matchScan("w").shuffle({"e"}), {.keys = {{"c = e"}}}),
            "a")
            .project({"a as k", "count"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("replicated side");
    auto logicalPlan = parseSelect(
        "SELECT x.k, count(*) "
        "FROM (SELECT a AS k, max(b) AS v FROM small GROUP BY a) x "
        "JOIN large ON x.v = large.d "
        "GROUP BY x.k");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("large")
            .hashJoinInner(
                matchScan("small").singleAggregation({"a"}, {"max(b) as v"}),
                {.keys = {{"d = v"}}})
            .singleAggregation({"a"}, {"count(*) as count"})
            .project({"a as k", "count"})
            .build());
    // Every task holds a copy of the aggregated side, so its key repeats
    // across tasks.
    optimizerOptions_.broadcastSizeLimit =
        OptimizerOptions{}.broadcastSizeLimit;
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchShuffledGroups(
            matchScan("large").hashJoinInner(
                matchScan("small")
                    .partialAggregation({"a"}, {"max(b) as v"})
                    .shuffle({"a"})
                    .localPartition({"a"})
                    .finalAggregation({"a"}, {"max(v) as v"})
                    .broadcast(),
                {.keys = {{"d = v"}}}),
            "a")
            .project({"a as k", "count"})
            .gather()
            .build());
  }
}

// Grouping on the element an Unnest produces shuffles. The Unnest keeps no
// colocated set here: it replicates no column, and its input's set is over the
// array it unnests.
TEST_F(AggregationTest, unnestColocation) {
  testConnector_->addTable("v", ROW("a", ARRAY(BIGINT())));
  optimizerOptions_.broadcastSizeLimit = 0;
  auto logicalPlan = parseSelect(
      "SELECT e, count(*) "
      "FROM (SELECT DISTINCT a FROM v) x "
      "CROSS JOIN UNNEST(x.a) AS w(e) "
      "GROUP BY e");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("v")
          .singleAggregation({"a"}, {})
          .unnest({}, {"a"})
          .aliases({"e"})
          .singleAggregation({"e"}, {"count(*) as count"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("v")
          .partialAggregation({"a"}, {})
          .shuffle({"a"})
          .localPartition({"a"})
          .finalAggregation({"a"}, {})
          .unnest({}, {"a"})
          .aliases({"e"})
          .partialAggregation({"e"}, {"count(*) as count"})
          .shuffle({"e"})
          .localPartition({"e"})
          .finalAggregation({"e"}, {"count(count) as count"})
          .gather()
          .build());
}

// A consumer that needs each key's rows on one task runs without a shuffle over
// a join that keeps the key's rows on one task: the single-row check of a
// scalar subquery on each outer row's ID, also behind a row numbering and
// behind an aggregation whose keys contain the ID, and a window, a per-key
// top-n and a DISTINCT with a LIMIT on a key unique on one side of the join.
TEST_F(AggregationTest, colocatedConsumers) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"c", "d"}, BIGINT()));
  optimizerOptions_.broadcastSizeLimit = 0;

  // The key 'a' of the aggregated side, before the join.
  const auto matchKeyed = [&]() {
    return matchScan("t")
        .partialAggregation({"a"}, {"max(b) as v"})
        .shuffle({"a"})
        .localPartition({"a"})
        .finalAggregation({"a"}, {"max(v) as v"});
  };

  // Each row of the aggregated side gets an ID, and a LEFT join keeps the rows
  // of an ID on its task.
  const auto matchLeftJoined = [&]() {
    return matchKeyed().assignUniqueId("row_id").shuffle({"v"}).hashJoin(
        matchScan("u").shuffle({"d"}),
        core::JoinType::kLeft,
        {.keys = {{"v = d"}}});
  };

  // An inner join keeps the rows of each key of the aggregated side on its
  // task.
  const auto matchJoined = [&]() {
    return matchKeyed().shuffle({"v"}).hashJoinInner(
        matchScan("u").shuffle({"d"}), {.keys = {{"v = d"}}});
  };

  {
    SCOPED_TRACE("scalar subquery");
    auto logicalPlan = parseSelect(
        "SELECT x.k, (SELECT u.c FROM u WHERE u.d = x.v) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .assignUniqueId("row_id")
            .hashJoin(
                matchScan("u"), core::JoinType::kLeft, {.keys = {{"v = d"}}})
            .enforceDistinct({"row_id"})
            .project({"a as k", "c"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchLeftJoined()
            .localPartition({"row_id"})
            .enforceDistinct({"row_id"})
            .project({"a as k", "c"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("window");
    auto logicalPlan = parseSelect(
        "SELECT x.k, u.c, sum(u.c) OVER (PARTITION BY x.k) AS s "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "JOIN u ON x.v = u.d");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(matchScan("u"), {.keys = {{"v = d"}}})
            .window({"sum(c) OVER (PARTITION BY a) as s"})
            .project({"a as k", "c", "s"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchJoined()
            .window({"sum(c) OVER (PARTITION BY a) as s"})
            .project({"a as k", "c", "s"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("per-key top-n");
    auto logicalPlan = parseSelect(
        "SELECT k, c "
        "FROM ("
        "  SELECT x.k, u.c, "
        "    row_number() OVER (PARTITION BY x.k ORDER BY u.c) AS rn "
        "  FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "  JOIN u ON x.v = u.d"
        ") "
        "WHERE rn <= 2");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(matchScan("u"), {.keys = {{"v = d"}}})
            .topNRowNumber({"a"}, {"c"}, 2, false)
            .project({"a as k", "c"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchJoined()
            .topNRowNumber({"a"}, {"c"}, 2, false)
            .project({"a as k", "c"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT with a LIMIT");
    auto logicalPlan = parseSelect(
        "SELECT DISTINCT x.k, u.c "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x "
        "JOIN u ON x.v = u.d "
        "LIMIT 5");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .hashJoinInner(matchScan("u"), {.keys = {{"v = d"}}})
            .singleAggregation({"a", "c"}, {})
            .finalLimit(0, 5)
            .project({"a as k", "c"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchJoined()
            .singleAggregation({"a", "c"}, {})
            .partialLimit(0, 5)
            .localGather()
            .finalLimit(0, 5)
            .gather()
            .finalLimit(0, 5)
            .project({"a as k", "c"})
            .build());
  }

  {
    SCOPED_TRACE("row numbering, then the single-row check");
    auto logicalPlan = parseSelect(
        "SELECT x.k, (SELECT u.c FROM u WHERE u.d = x.v LIMIT 2) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .assignUniqueId("row_id")
            .hashJoin(
                matchScan("u"), core::JoinType::kLeft, {.keys = {{"v = d"}}})
            .rowNumber({"row_id"}, 2)
            .enforceDistinct({"row_id"})
            .project({"a as k", "c"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchLeftJoined()
            .localPartition({"row_id"})
            .rowNumber({"row_id"}, 2)
            .enforceDistinct({"row_id"})
            .project({"a as k", "c"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("grouped body, then the single-row check");
    auto logicalPlan = parseSelect(
        "SELECT x.k, (SELECT count(*) FROM u WHERE u.d < x.v GROUP BY u.c) "
        "FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a"}, {"max(b) as v"})
            .assignUniqueId("row_id")
            .nestedLoopJoinLeft(
                matchScan("u").project({"c", "d", "true as marker"}), "v > d")
            .singleAggregation(
                {"row_id", "c"},
                {"count() filter (where marker) as n",
                 "arbitrary(a) as a",
                 "arbitrary(marker) as real_group"})
            .enforceDistinct({"row_id"})
            .project({"a as k", "if(real_group, n, null)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchKeyed()
            .assignUniqueId("row_id")
            .nestedLoopJoinLeft(
                matchScan("u")
                    .project({"c", "d", "true as marker"})
                    .broadcast(),
                "v > d")
            .partialAggregation(
                {"row_id", "c"},
                {"count() filter (where marker) as n",
                 "arbitrary(a) as a",
                 "arbitrary(marker) as real_group"})
            .localPartition({"row_id"})
            .finalAggregation(
                {"row_id", "c"},
                {"count(n) as n",
                 "arbitrary(a) as a",
                 "arbitrary(real_group) as real_group"})
            .enforceDistinct({"row_id"})
            .project({"a as k", "if(real_group, n, null)"})
            .gather()
            .build());
  }
}

TEST_F(AggregationTest, bucketedAggregation) {
  // Table 't' bucketed on 'k' with ~100 rows per (k, g) group, so grouping by
  // [k, g] reduces cardinality ~100x.
  testConnector_->addTable(
      "t",
      ROW({"k", "g", "v"}, {BIGINT(), BIGINT(), DOUBLE()}),
      velox::ROW({}),
      connector::TestBucketSpec{{"k"}, 128});
  testConnector_->setStats(
      "t",
      1'000'000,
      {{"k", {.numDistinct = 1'000}},
       {"g", {.numDistinct = 10}},
       {"v", {.numDistinct = 500'000}}});
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .aggregate({"k", "g"}, {"sum(v)"})
                         .build();

  {
    SCOPED_TRACE("multiple drivers: partial reduces before the local exchange");
    auto matcher = matchScan("t").localAggregation({"k", "g"}, {"sum(v) as s"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(
            logicalPlan, {.maxRemotePartitions = 4, .maxLocalPartitions = 4})
            .plan,
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  {
    SCOPED_TRACE("single driver: no local exchange, single-step aggregation");
    auto matcher = matchScan("t").multiThreaded(false).singleAggregation(
        {"k", "g"}, {"sum(v)"});
    AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(
            logicalPlan, {.maxRemotePartitions = 4, .maxLocalPartitions = 1})
            .plan,
        matcher.bucketed().fragmentWidth(4).gather().build());
  }
}

// An aggregation over a join, grouped on a key unique on one input and on a
// column of the other, has its input pre-grouped on that key: the join probes
// with the input unique on it, even when that input is the smaller one.
TEST_F(AggregationTest, partiallyPreGrouped) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()))
      ->setStats(
          1'000'000,
          {{"a", {.numDistinct = 100'000}}, {"b", {.numDistinct = 100'000}}});
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()))
      ->setStats(
          150'000,
          {{"x", {.numDistinct = 100'000}}, {"y", {.numDistinct = 100}}});

  auto logicalPlan = parseSelect(
      "SELECT v.k, u.y, count(*) "
      "FROM (SELECT a AS k, max(b) AS m FROM t GROUP BY a) v "
      "JOIN u ON v.m = u.x "
      "GROUP BY v.k, u.y");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .singleAggregation({"a"}, {"max(b) as m"})
          .hashJoinInner(matchScan("u"), {.keys = {{"m = x"}}})
          .preGroupedAggregation({"a", "y"}, {"a"}, {"count(*) as count"})
          .project({"a as k", "y", "count"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("t")
          .distributedAggregation({"a"}, {"max(b) as m"})
          .hashJoinInner(matchScan("u").broadcast(), {.keys = {{"m = x"}}})
          .preGroupedAggregation({"a", "y"}, {"a"}, {"count(*) as count"})
          .project({"a as k", "y", "count"})
          .gather()
          .build());
}

// A join under a GROUP BY that includes the join key shuffles both inputs on
// that key, so the aggregation runs where the join does, without a shuffle of
// its own. This holds whether or not the other
// grouping keys have stats.
TEST_F(AggregationTest, joinPlannedForGrouping) {
  auto t = testConnector_->addTable("t", ROW({"t_k", "a"}, BIGINT()));
  auto u = testConnector_->addTable("u", ROW({"u_k", "b"}, BIGINT()));

  for (const bool withStats : {true, false}) {
    SCOPED_TRACE(fmt::format("withStats: {}", withStats));
    std::unordered_map<std::string, connector::ColumnStatistics> tStats{
        {"t_k", {.numDistinct = 100'000}}};
    std::unordered_map<std::string, connector::ColumnStatistics> uStats{
        {"u_k", {.numDistinct = 100'000}}};
    if (withStats) {
      tStats["a"] = {.numDistinct = 1'000};
      uStats["b"] = {.numDistinct = 1'000};
    }
    t->setStats(10'000'000, tStats);
    u->setStats(200'000, uStats);

    auto logicalPlan = parseSelect(
        "SELECT t_k, a, b, count(*) "
        "FROM t JOIN u ON t_k = u_k "
        "GROUP BY t_k, a, b");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .hashJoinInner(matchScan("u"), {.keys = {{"t_k = u_k"}}})
            .singleAggregation({"t_k", "a", "b"}, {"count(*) as count"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .shuffle({"t_k"})
            .hashJoinInner(
                matchScan("u").shuffle({"u_k"}), {.keys = {{"t_k = u_k"}}})
            .localAggregation({"t_k", "a", "b"}, {"count(*) as count"})
            .gather()
            .build());
  }
}

TEST_F(AggregationTest, uniqueInput) {
  // Grouping by a superset of a unique key puts each group in one row, so the
  // aggregation runs where the rows are read, without an exchange. A filter
  // that makes a key column constant leaves the rest of the key unique.
  auto definition =
      connector::TableDefinition::create(ROW({"k1", "k2", "g"}, BIGINT()), {});
  definition.primaryKey = {"k1", "k2"};
  testConnector_->addTable("v", std::move(definition));

  {
    SCOPED_TRACE("primary key");
    const auto logicalPlan = parseSelect(
        "SELECT k1, k2, g, count(*) AS n "
        "FROM v "
        "GROUP BY k1, k2, g");

    auto matcher =
        matchScan("v").streamingAggregation({"k1", "k2", "g"}, {"count(*)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan), matcher.gather().build());
  }

  {
    SCOPED_TRACE("primary key with a constant column");
    const auto logicalPlan = parseSelect(
        "SELECT k1, g, count(*) AS n "
        "FROM v "
        "WHERE k2 = 1 "
        "GROUP BY k1, g");

    auto matcher = matchScan("v")
                       .filter("k2 = 1")
                       .project({"k1", "g"})
                       .streamingAggregation({"k1", "g"}, {"count(*)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan), matcher.gather().build());
  }
}

// TODO: Add tests for maybeProject() cost tracking once Project::unitCost is
// implemented (currently 0, see the TODO in Project::Project). The
// optimizationCost() helper is available for verifying cost differences between
// plans with and without projections.

TEST_F(AggregationTest, groupingSets) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), BIGINT(), DOUBLE()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .rollup({"a", "b"}, {"sum(c) as total"}, "gid")
                         .build();

  // Single-node plan shape.
  {
    auto plan = toSingleNodePlan(logicalPlan);

    // ROLLUP(a, b) expands to grouping sets: {a, b}, {a}, {}.
    // Grouping keys get auto-generated output names in GroupId.
    auto matcher =
        matchScan("t")
            .groupId({{"a", "b"}, {"a"}, {}}, {"c"}, "gid")
            .singleAggregation({"a", "b", "gid"}, {"sum(c) as total"})
            .project({"a", "b", "total", "gid"})
            .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Distributed plan shape.
  {
    auto matcher =
        matchScan("t")
            .groupId({{"a", "b"}, {"a"}, {}}, {"c"}, "gid")
            .distributedAggregation({"a", "b", "gid"}, {"sum(c) as total"})
            .project({"a", "b", "total", "gid"})
            .gather()
            .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(logicalPlan), matcher);
  }
}

// Verifies that a grouping key can also be an aggregation input.
// SELECT a, SUM(a) FROM t GROUP BY ROLLUP(a) requires 'a' to appear both as
// a grouping key (subject to NULL-ing) and as an aggregation input (preserved).
TEST_F(AggregationTest, groupingSetsKeyIsAggInput) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), DOUBLE()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .rollup({"a"}, {"sum(a) as total"}, "gid")
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .groupId({{"a"}, {}}, {"a"}, "gid", {{"a", "key_a"}})
                     .singleAggregation({"key_a", "gid"}, {"sum(a) as total"})
                     .project({"key_a as a", "total", "gid"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// TODO: Identical grouping sets compute separately today. Follow-up
// optimization: detect identical sets, compute once, and replicate rows.
TEST_F(AggregationTest, groupingSetsCrossSetOptimization) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), BIGINT(), DOUBLE()}));

  // GROUP BY GROUPING SETS ((a, b), (b, a), (a, b)) — all three sets are
  // order-insensitively identical but treated as separate sets today.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .aggregate(
              {{"a", "b"}, {"b", "a"}, {"a", "b"}}, {"count(1) as c"}, "gid")
          .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .groupId({{"a", "b"}, {"b", "a"}, {"a", "b"}}, {}, "gid")
                     .singleAggregation({"a", "b", "gid"}, {"count(1) as c"})
                     .project({"a", "b", "c", "gid"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Verifies aggregation with GROUPING SETS that contain no empty set —
// exercises both single-node and distributed plan shapes.
TEST_F(AggregationTest, groupingSetsNoGlobalSet) {
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), BIGINT(), DOUBLE()}));

  // GROUPING SETS ((a), (b)) — no empty set.
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .aggregate({{"a"}, {"b"}}, {"count(1) as c"}, "gid")
                         .build();

  // Single-node plan.
  {
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t")
                       .groupId({{"a"}, {"b"}}, {}, "gid")
                       .singleAggregation({"a", "b", "gid"}, {"count(1) as c"})
                       .project({"a", "b", "c", "gid"})
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Distributed plan — without global sets, the optimizer chooses
  // split (partial + final) aggregation based on cost.
  {
    auto matcher = matchScan("t")
                       .groupId({{"a"}, {"b"}}, {}, "gid")
                       .partialAggregation({"a", "b", "gid"}, {"count(1) as c"})
                       .shuffle()
                       .localPartition()
                       .finalAggregation({"a", "b", "gid"}, {"count(c) as c"})
                       .project({"a", "b", "c", "gid"})
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(logicalPlan), matcher);
  }
}

// Verifies a per-aggregate ORDER BY with a global grouping set plans
// single-step.
TEST_F(AggregationTest, groupingSetsOrderByWithGlobalSet) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("t");
  };

  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("t")
          .rollup({"a"}, {"array_agg(b ORDER BY b) as arr"}, "gid")
          .build();

  // Single-node plan shape.
  {
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher =
        matchScan("t")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .singleAggregation({"a", "gid"}, {"array_agg(b ORDER BY b) as arr"})
            .project({"a", "arr", "gid"})
            .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Distributed plan shape.
  {
    auto matcher =
        matchScan("t")
            .groupId({{"a"}, {}}, {"b"}, "gid")
            .gather()
            .localPartition({"a", "gid"})
            .singleAggregation({"a", "gid"}, {"array_agg(b ORDER BY b) as arr"})
            .project({"a", "arr", "gid"})
            .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(logicalPlan), matcher);
  }
}

// Literal-only aggregate args (count(1)) — aggregation inputs list passed to
// GroupId should be empty since literals are not column references.
TEST_F(AggregationTest, groupingSetsLiteralArgs) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .rollup({"a"}, {"count(1) as c"}, "gid")
                         .build();

  // Single-node plan — GroupId has empty aggregation inputs.
  {
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t")
                       .groupId({{"a"}, {}}, {}, "gid")
                       .singleAggregation({"a", "gid"}, {"count(1) as c"})
                       .project({"a", "c", "gid"})
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // Distributed plan.
  {
    auto matcher = matchScan("t")
                       .groupId({{"a"}, {}}, {}, "gid")
                       .partialAggregation({"a", "gid"}, {"count(1) as c"})
                       .shuffle()
                       .localPartition()
                       .finalAggregation({"a", "gid"}, {"count(c) as c"})
                       .project({"a", "c", "gid"})
                       .gather()
                       .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(logicalPlan), matcher);
  }
}

TEST_F(AggregationTest, mask) {
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {},
              {"sum(n_nationkey) FILTER (WHERE n_nationkey > 10)",
               "avg(n_regionkey)"})
          .build();

  const std::vector<std::string> projection = {
      "n_nationkey", "n_nationkey > 10 as mask", "n_regionkey"};

  auto matcher =
      matchScan("nation")
          .project(projection)
          .singleAggregation(
              {}, {"sum(n_nationkey) FILTER (mask)", "avg(n_regionkey)"})
          .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  // The mask applies to the partial aggregation only; the final aggregation
  // combines already-masked values.
  auto distributedMatcher =
      matchScan("nation")
          .project(projection)
          .partialAggregation(
              {},
              {"sum(n_nationkey) FILTER (mask) as s", "avg(n_regionkey) as a"})
          .shuffle()
          .localPartition()
          .finalAggregation({}, {"sum(s)", "avg(a)"})
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, ifToMask) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .project(
                             {"if(b > 0, a, null) as x",
                              "if(c > 0, a, null) as y",
                              "if(b > 0, c, null) as w",
                              "b",
                              "if(b > 0, a, null) as z"})
                         .aggregate(
                             {},
                             {"sum(x)",
                              "sum(y) FILTER (WHERE b < 100)",
                              "sum(w)",
                              "array_agg(z)"})
                         .build();

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("t")
          .project(
              {"a",
               "b > 0 as m1",
               "b < 100 AND c > 0 as m2",
               "c",
               "if(b > 0, a, null) as p"})
          .singleAggregation(
              {},
              {"sum(a) FILTER (WHERE m1)",
               "sum(a) FILTER (WHERE m2)",
               "sum(c) FILTER (WHERE m1)",
               "array_agg(p)"})
          .build());
}

TEST_F(AggregationTest, distinctAggregate) {
  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("nation")
                         .aggregate({}, {"count(distinct n_regionkey)"})
                         .build();

  auto matcher = matchScan("nation")
                     .singleAggregation({}, {"count(distinct n_regionkey)"})
                     .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  // With several drivers or workers, the distinct values are deduplicated by an
  // aggregation over the distinct key before being counted.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("nation")
          .localAggregation({"n_regionkey"}, {})
          .localAggregation({}, {"count(n_regionkey)"})
          .build());
  auto distributedMatcher =
      matchScan("nation")
          .partialAggregation({"n_regionkey"}, {})
          .shuffle()
          .localPartition()
          .finalAggregation({"n_regionkey"}, {})
          .partialAggregation({}, {"count(n_regionkey) as c"})
          .shuffle()
          .localPartition()
          .finalAggregation({}, {"count(c)"})
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, orderedAggregate) {
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {"n_regionkey"},
              {"array_agg(n_nationkey ORDER BY n_nationkey DESC)",
               "array_agg(n_name ORDER BY n_nationkey)"})
          .build();

  auto matcher = matchScan("nation")
                     .singleAggregation(
                         {"n_regionkey"},
                         {"array_agg(n_nationkey ORDER BY n_nationkey DESC)",
                          "array_agg(n_name ORDER BY n_nationkey)"})
                     .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  // An ordered aggregate cannot be split into partial and final steps.
  auto distributedMatcher =
      matchScan("nation")
          .distributedSingleAggregation(
              {"n_regionkey"},
              {"array_agg(n_nationkey ORDER BY n_nationkey DESC)",
               "array_agg(n_name ORDER BY n_nationkey)"})
          .shuffle()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, maskWithOrderedAggregate) {
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {"n_regionkey"},
              {"array_agg(n_name ORDER BY n_nationkey) FILTER (WHERE n_nationkey < 20)"})
          .build();

  const std::vector<std::string> projection = {
      "n_regionkey", "n_name", "n_nationkey < 20 as mask", "n_nationkey"};

  auto matcher =
      matchScan("nation")
          .project(projection)
          .singleAggregation(
              {"n_regionkey"},
              {"array_agg(n_name ORDER BY n_nationkey) FILTER (mask)"})
          .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  auto distributedMatcher =
      matchScan("nation")
          .shuffle()
          .localPartition()
          .project(projection)
          .singleAggregation(
              {"n_regionkey"},
              {"array_agg(n_name ORDER BY n_nationkey) FILTER (mask)"})
          .shuffle()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, dedupDistinctAggregates) {
  // DISTINCT is dropped from aggregates that ignore duplicates, which makes
  // several of these the same aggregate; the trailing project restores the
  // requested output order.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {},
              {"bool_and(DISTINCT n_nationkey % 2 = 0)",
               "bool_or(DISTINCT n_regionkey % 2 = 0)",
               "bool_and(n_nationkey % 2 = 0)",
               "bool_or(DISTINCT n_nationkey % 2 = 0)",
               "bool_and(DISTINCT n_nationkey % 2 = 0) FILTER (WHERE n_nationkey > 10)",
               "bool_or(DISTINCT n_nationkey % 2 = 0) FILTER (WHERE n_nationkey < 20)"})
          .build();

  auto matcher = matchScan("nation")
                     .project(
                         {"n_nationkey % 2 = 0 as m1",
                          "n_regionkey % 2 = 0 as m2",
                          "n_nationkey > 10 as m3",
                          "n_nationkey < 20 as m4"})
                     .singleAggregation(
                         {},
                         {"bool_and(m1) as agg1",
                          "bool_or(m2) as agg2",
                          "bool_or(m1) as agg3",
                          "bool_and(m1) FILTER (WHERE m3) as agg4",
                          "bool_or(m1) FILTER (WHERE m4) as agg5"})
                     .project({"agg1", "agg2", "agg1", "agg3", "agg4", "agg5"})
                     .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  auto distributedMatcher = matchScan("nation")
                                .project(
                                    {"n_nationkey % 2 = 0 as m1",
                                     "n_regionkey % 2 = 0 as m2",
                                     "n_nationkey > 10 as m3",
                                     "n_nationkey < 20 as m4"})
                                .partialAggregation(
                                    {},
                                    {"bool_and(m1)",
                                     "bool_or(m2)",
                                     "bool_or(m1)",
                                     "bool_and(m1) FILTER (WHERE m3)",
                                     "bool_or(m1) FILTER (WHERE m4)"})
                                .shuffle()
                                .localPartition()
                                .finalAggregation()
                                .project()
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, dropOrderByFromOrderInsensitiveAggregates) {
  // sum and count do not depend on input order, so their ORDER BY is dropped,
  // which makes the first two the same aggregate.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {},
              {"sum(n_nationkey ORDER BY n_regionkey)",
               "sum(n_nationkey ORDER BY n_nationkey DESC, n_regionkey)",
               "count(n_regionkey ORDER BY n_nationkey)",
               "sum(n_nationkey ORDER BY n_regionkey) FILTER (WHERE n_nationkey > 10)",
               "count(n_regionkey ORDER BY n_nationkey) FILTER (WHERE n_nationkey < 20)"})
          .build();

  auto matcher = matchScan("nation")
                     .project(
                         {"n_nationkey",
                          "n_regionkey",
                          "n_nationkey > 10 as m1",
                          "n_nationkey < 20 as m2"})
                     .singleAggregation(
                         {},
                         {"sum(n_nationkey) as agg1",
                          "count(n_regionkey) as agg2",
                          "sum(n_nationkey) FILTER (WHERE m1) as agg3",
                          "count(n_regionkey) FILTER (WHERE m2) as agg4"})
                     .project({"agg1", "agg1", "agg2", "agg3", "agg4"})
                     .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  auto distributedMatcher = matchScan("nation")
                                .project(
                                    {"n_nationkey",
                                     "n_regionkey",
                                     "n_nationkey > 10 as m1",
                                     "n_nationkey < 20 as m2"})
                                .partialAggregation(
                                    {},
                                    {"sum(n_nationkey)",
                                     "count(n_regionkey)",
                                     "sum(n_nationkey) FILTER (WHERE m1)",
                                     "count(n_regionkey) FILTER (WHERE m2)"})
                                .shuffle()
                                .localPartition()
                                .finalAggregation()
                                .project()
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

// The ORDER BY of an order-insensitive aggregate is never translated, so
// nothing it reads reaches the plan.
TEST_F(AggregationTest, orderInsensitiveOrderByNotTranslated) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x"}, BIGINT()));

  auto matcher = matchScan("t", ROW("a", BIGINT()))
                     .singleAggregation({}, {"sum(a)"})
                     .build();

  {
    auto logicalPlan = parseSelect("SELECT sum(a ORDER BY b) FROM t");
    AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
  }

  {
    auto logicalPlan =
        parseSelect("SELECT sum(a ORDER BY (SELECT max(x) FROM u)) FROM t");
    AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
  }
}

// A DISTINCT whose rows reach only a consumer that ignores duplicates is
// removed: an aggregation that ignores duplicates, or a semi-join's build side.
TEST_F(AggregationTest, redundantDistinct) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  {
    SCOPED_TRACE("UNION of DISTINCT inputs");
    auto logicalPlan = parseSelect(
        "SELECT DISTINCT a + 1 AS k, b AS v FROM t "
        "UNION "
        "SELECT DISTINCT x + 1, y FROM u");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .project({"a + 1 as k", "b as v"})
            .localPartition(matchScan("u").project({"x + 1", "y"}))
            .singleAggregation({"k", "v"}, {})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .project({"a + 1 as k", "b as v"})
            .localPartition(matchScan("u").project({"x + 1", "y"}))
            .distributedAggregation({"k", "v"}, {})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("max ignores duplicates");
    auto logicalPlan = parseSelect(
        "SELECT a, max(b) FROM (SELECT DISTINCT a, b FROM t) GROUP BY a");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"max(b)"}).build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .distributedAggregation({"a"}, {"max(b)"})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("DISTINCT aggregate ignores duplicates");
    auto logicalPlan = parseSelect(
        "SELECT a, count(DISTINCT b) FROM (SELECT DISTINCT a, b FROM t) "
        "GROUP BY a");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t").singleAggregation({"a"}, {"count(DISTINCT b)"}).build());
  }

  {
    SCOPED_TRACE("HAVING reads an aggregate result");
    auto logicalPlan = parseSelect(
        "SELECT DISTINCT a FROM ("
        "  SELECT a FROM t GROUP BY a, b HAVING count(*) > 1)");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a", "b"}, {"count(*) as c"})
            .filter("c > 1")
            .singleAggregation({"a"}, {})
            .build());
  }

  {
    SCOPED_TRACE("The consumer reads an aggregate result");
    auto logicalPlan = parseSelect(
        "SELECT DISTINCT a, c FROM ("
        "  SELECT a, b, count(*) AS c FROM t GROUP BY a, b)");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a", "b"}, {"count(*) as c"})
            .singleAggregation({"a", "c"}, {})
            .build());
  }

  {
    SCOPED_TRACE("Semi-join build side");
    auto logicalPlan =
        parseSelect("SELECT a FROM t WHERE a IN (SELECT DISTINCT x FROM u)");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .hashJoinLeftSemiFilter(matchScan("u"), {.keys = {{"a = x"}}})
            .build());
  }

  {
    SCOPED_TRACE("sum counts each duplicate");
    auto logicalPlan = parseSelect(
        "SELECT a, sum(b) FROM (SELECT DISTINCT a, b FROM t) GROUP BY a");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a", "b"}, {})
            .singleAggregation({"a"}, {"sum(b)"})
            .build());
  }

  {
    SCOPED_TRACE("Each copy of a row draws its own rand()");
    auto logicalPlan = parseSelect(
        "SELECT DISTINCT a FROM (SELECT DISTINCT a, b FROM t) "
        "WHERE b > rand()");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan),
        matchScan("t")
            .singleAggregation({"a", "b"}, {})
            .filter("cast(b as double) > rand()")
            .singleAggregation({"a"}, {})
            .build());
  }
}

TEST_F(AggregationTest, dedupDistinctAndOrderedAggregates) {
  // Both DISTINCT and ORDER BY are dropped from aggregates that ignore them,
  // leaving three distinct aggregates for four requested ones.
  auto logicalPlan =
      lp::PlanBuilder(makeContext())
          .tableScan("nation")
          .aggregate(
              {},
              {
                  "bool_and(DISTINCT n_nationkey % 2 = 0 ORDER BY n_nationkey % 2 = 0)",
                  "bool_or(DISTINCT n_nationkey % 2 = 0 ORDER BY n_nationkey % 2 = 0 DESC)",
                  "bool_and(n_nationkey % 2 = 0 ORDER BY n_nationkey % 2 = 0)",
                  "bool_and(DISTINCT n_nationkey % 2 = 0 ORDER BY n_nationkey % 2 = 0) FILTER (WHERE n_nationkey > 10)",
              })
          .build();

  auto matcher =
      matchScan("nation")
          .project({"n_nationkey % 2 = 0 as m1", "n_nationkey > 10 as m2"})
          .singleAggregation(
              {},
              {"bool_and(m1) as agg1",
               "bool_or(m1) as agg2",
               "bool_and(m1) FILTER (WHERE m2) as agg3"})
          .project({"agg1", "agg2", "agg1", "agg3"})
          .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  auto distributedMatcher =
      matchScan("nation")
          .project({"n_nationkey % 2 = 0 as m1", "n_nationkey > 10 as m2"})
          .partialAggregation(
              {},
              {
                  "bool_and(m1)",
                  "bool_or(m1)",
                  "bool_and(m1) FILTER (WHERE m2)",
              })
          .shuffle()
          .localPartition()
          .finalAggregation()
          .project()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan), distributedMatcher);
}

TEST_F(AggregationTest, alwaysPlanPartialAggregation) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {DOUBLE(), DOUBLE(), VARCHAR()}));

  optimizerOptions_.alwaysPlanPartialAggregation = true;

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("numbers", {"a", "b"})
                         .aggregate({"a"}, {"sum(a + b)"})
                         .build();

  // A single driver has nothing to combine, so the aggregation stays whole.
  auto matcher = matchScan("numbers")
                     .project({"a", "a + b as ab"})
                     .singleAggregation({"a"}, {"sum(ab)"})
                     .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

  auto multiDriverMatcher = matchScan("numbers")
                                .project({"a", "a + b as ab"})
                                .partialAggregation({"a"}, {"sum(ab)"})
                                .localPartition()
                                .finalAggregation()
                                .build();
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/2), multiDriverMatcher);
}

} // namespace
} // namespace facebook::axiom::optimizer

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

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class TableSampleTest : public test::QueryTestBase {
 protected:
  lp::LogicalPlanNodePtr parseSampledScan(const std::string& sample) {
    return parseSelect("SELECT * FROM t TABLESAMPLE " + sample);
  }
};

TEST_F(TableSampleTest, bernoulli) {
  testConnector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  // BERNOULLI samples each row independently, lowered to filter(rand() < p).
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSampledScan("BERNOULLI (10)")),
      matchScan("t").filter("rand() < 0.1").build());

  // 100% is a no-op passthrough.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSampledScan("BERNOULLI (100)")),
      matchScan("t").build());

  // 0% produces an empty result.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSampledScan("BERNOULLI (0)")),
      matchValues().build());
}

TEST_F(TableSampleTest, system) {
  testConnector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  // Returns the single fragment's plan node and its scan records.
  auto planSampled = [&](const lp::LogicalPlanNodePtr& logicalPlan) {
    auto result = planVelox(
        logicalPlan, {.maxRemotePartitions = 1, .maxLocalPartitions = 1});
    EXPECT_EQ(result.plan->stages().size(), 1);
    const auto& fragment = result.plan->stages().at(0);
    return std::make_pair(
        fragment.plan, result.plan->scansOf(fragment.id).scans);
  };

  // SYSTEM samples whole splits, so the percentage rides on the scan's split
  // generation with no per-row filter.
  {
    const auto& [plan, scans] = planSampled(parseSampledScan("SYSTEM (50)"));
    AXIOM_ASSERT_PLAN(plan, matchScan("t").build());
    ASSERT_EQ(scans.size(), 1);
    ASSERT_TRUE(scans.begin()->second.samplePercentage.has_value());
    EXPECT_EQ(*scans.begin()->second.samplePercentage, 50);
  }

  // 100% is a no-op passthrough: a plain scan with nothing sampled.
  {
    const auto& [plan, scans] = planSampled(parseSampledScan("SYSTEM (100)"));
    AXIOM_ASSERT_PLAN(plan, matchScan("t").build());
    ASSERT_EQ(scans.size(), 1);
    EXPECT_FALSE(scans.begin()->second.samplePercentage.has_value());
  }

  // 0% produces an empty result: no scan, nothing sampled.
  {
    const auto& [plan, scans] = planSampled(parseSampledScan("SYSTEM (0)"));
    AXIOM_ASSERT_PLAN(plan, matchValues().build());
    EXPECT_TRUE(scans.empty());
  }

  // SYSTEM over a filtered or projected table samples the table's scan.
  {
    const auto& [plan, scans] = planSampled(parseSelect(
        "SELECT * FROM (SELECT a FROM t WHERE b > 1) TABLESAMPLE SYSTEM (50)"));
    AXIOM_ASSERT_PLAN(
        plan, matchScan("t").filter("b > 1").project({"a"}).build());
    ASSERT_EQ(scans.size(), 1);
    ASSERT_TRUE(scans.begin()->second.samplePercentage.has_value());
    EXPECT_EQ(*scans.begin()->second.samplePercentage, 50);
  }
  {
    const auto& [plan, scans] = planSampled(parseSelect(
        "SELECT * FROM (SELECT a + b AS c FROM t) TABLESAMPLE SYSTEM (50)"));
    AXIOM_ASSERT_PLAN(plan, matchScan("t").project({"a + b AS c"}).build());
    ASSERT_EQ(scans.size(), 1);
    ASSERT_TRUE(scans.begin()->second.samplePercentage.has_value());
    EXPECT_EQ(*scans.begin()->second.samplePercentage, 50);
  }

  // Nested SYSTEM samples of one table multiply their rates.
  {
    const auto& [plan, scans] = planSampled(parseSelect(
        "SELECT * "
        "FROM (SELECT * FROM t TABLESAMPLE SYSTEM (50)) "
        "TABLESAMPLE SYSTEM (10)"));
    AXIOM_ASSERT_PLAN(plan, matchScan("t").build());
    ASSERT_EQ(scans.size(), 1);
    ASSERT_TRUE(scans.begin()->second.samplePercentage.has_value());
    EXPECT_EQ(*scans.begin()->second.samplePercentage, 5);
  }

  // SYSTEM over anything other than a table, optionally filtered or projected,
  // fails.
  testConnector_->addTable("u", ROW({"a", "b"}, INTEGER()));
  for (
      const auto* sql : {
          "SELECT * FROM (VALUES (1)) AS v (x) TABLESAMPLE SYSTEM (50)",
          "SELECT * FROM (SELECT count(*) AS c FROM t) TABLESAMPLE SYSTEM (50)",
          "SELECT * FROM (SELECT DISTINCT a FROM t) TABLESAMPLE SYSTEM (50)",
          "SELECT * "
          "FROM (SELECT a, row_number() OVER (ORDER BY b) AS r FROM t) "
          "TABLESAMPLE SYSTEM (50)",
          "SELECT * FROM (SELECT a FROM t LIMIT 10) TABLESAMPLE SYSTEM (50)",
          "SELECT * "
          "FROM (SELECT t.a FROM t JOIN u ON t.b = u.b) "
          "TABLESAMPLE SYSTEM (50)",
          "SELECT * "
          "FROM (SELECT a FROM t UNION ALL SELECT a FROM u) "
          "TABLESAMPLE SYSTEM (50)",
      }) {
    SCOPED_TRACE(sql);
    VELOX_ASSERT_THROW(
        planVelox(
            parseSelect(sql),
            {.maxRemotePartitions = 1, .maxLocalPartitions = 1}),
        "TABLESAMPLE SYSTEM input must be a table, optionally filtered or "
        "projected");
  }
}

TEST_F(TableSampleTest, explainShowsSampleRate) {
  testConnector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  auto explain = [&](const std::string& sample) {
    return planVelox(
               parseSampledScan(sample),
               {.maxRemotePartitions = 1, .maxLocalPartitions = 1})
        .plan->toString();
  };

  EXPECT_EQ(
      explain("SYSTEM (50)"),
      "Fragment 1: SINGLE:\n"
      "-- TableScan[0][\"default\".\"t\"] -> a:INTEGER, b:INTEGER\n"
      "   sample: 50%\n\n");

  // A fractional rate in scientific notation is accepted.
  EXPECT_EQ(
      explain("SYSTEM (1E-1)"),
      "Fragment 1: SINGLE:\n"
      "-- TableScan[0][\"default\".\"t\"] -> a:INTEGER, b:INTEGER\n"
      "   sample: 0.1%\n\n");
}

TEST_F(TableSampleTest, sampledCardinality) {
  testConnector_->addTable("big", ROW({"bk", "bv"}, BIGINT()))
      ->setStats(100'000, {{"bk", {.numDistinct = 100'000}}});
  testConnector_->addTable("small", ROW({"sk", "sv"}, BIGINT()))
      ->setStats(1'000, {{"sk", {.numDistinct = 1'000}}});

  auto planSingleNode = [&](const std::string& big) {
    return toSingleNodePlan(parseSelect(
        "SELECT bk, bv, sv FROM " + big + " JOIN small ON bk = sk"));
  };

  auto matchJoin = [&](const std::string& probe, const std::string& build) {
    return matchScan(probe).hashJoinInner(matchScan(build)).build();
  };

  // Unsampled, 'small' (1K rows) is the smaller side.
  AXIOM_ASSERT_PLAN(planSingleNode("big"), matchJoin("big", "small"));

  // Sampling 'big' to 0.5% (~500 rows) makes it the smaller side.
  AXIOM_ASSERT_PLAN(
      planSingleNode("big TABLESAMPLE SYSTEM (0.5)"),
      matchJoin("small", "big"));
}

} // namespace
} // namespace facebook::axiom::optimizer

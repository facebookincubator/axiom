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

#include "axiom/logical_plan/PlanPrinter.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/GraphBuilder.h"
#include "axiom/logical_plan/GraphMatchBuilder.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/sql/presto/PrestoStandardFunctions.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

class PlanPrinterTest : public testing::Test {
 protected:
  static PlanBuilder makePlanBuilder() {
    return PlanBuilder(DuckSql::context());
  }

  static constexpr auto kTestConnectorId = "test";
  static constexpr auto kDefaultSchema =
      connector::TestConnector::kDefaultSchema;

  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    context_.connectorContext = connector::makeTestContext("test");
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();

    connector_ = std::make_shared<connector::TestConnector>(kTestConnectorId);
    connector_->addTable(
        "test",
        ROW({"a", "b", "c", "d", "e"},
            {BIGINT(),
             DOUBLE(),
             VARCHAR(),
             ARRAY(BIGINT()),
             MAP(INTEGER(), REAL())}));
    velox::connector::registerConnector(connector_);
    connector::ConnectorMetadataRegistry::global().insert(
        kTestConnectorId, connector_->metadata());
  }

  void TearDown() override {
    connector::ConnectorMetadataRegistry::global().erase(kTestConnectorId);
    velox::connector::unregisterConnector(kTestConnectorId);
    connector_.reset();
  }

  static std::vector<std::string> toLines(const LogicalPlanNodePtr& plan) {
    auto text = PlanPrinter::toText(*plan);
    return toLines(text);
  }

  static std::vector<std::string> toSummaryLines(
      const LogicalPlanNodePtr& plan,
      const PlanSummaryOptions& options = {}) {
    auto text = PlanPrinter::summarizeToText(*plan, options);
    return toLines(text);
  }

  static std::vector<std::string> toSkeletonLines(
      const LogicalPlanNodePtr& plan) {
    auto text = PlanPrinter::toSkeletonText(*plan);
    return toLines(text);
  }

  static std::vector<std::string> toLines(const std::string& text) {
    LOG(INFO) << std::endl << text;

    std::vector<std::string> lines;
    folly::split('\n', text, lines);

    return lines;
  }

  std::shared_ptr<connector::TestConnector> connector_;

  PlanBuilder::Context context_{DuckSql::context(
      std::string(kTestConnectorId),
      std::string(kDefaultSchema))};
};

TEST_F(PlanPrinterTest, values) {
  auto plan =
      makePlanBuilder()
          .values(
              ROW("a", BIGINT()), std::vector<Variant>{Variant::row({123LL})})
          .filter("a > 10")
          .with({"a + 2 as b"})
          .project({"a + b as c"})
          .sort({"c DESC"})
          .limit(5)
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Limit"),
          testing::StartsWith("  - Sort"),
          testing::StartsWith("    - Project"),
          testing::StartsWith("        c := plus(a, b)"),
          testing::StartsWith("      - Project"),
          testing::StartsWith("          a := a"),
          testing::StartsWith("          b := plus(a, 2)"),
          testing::StartsWith("        - Filter: gt(a, 10)"),
          testing::StartsWith("          - Values"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- LIMIT [5]: 1 fields: c BIGINT"),
          testing::Eq("      limit: 5"),
          testing::Eq("  - SORT [4]: 1 fields: c BIGINT"),
          testing::Eq("    - PROJECT [3]: 1 fields: c BIGINT"),
          testing::Eq("          expressions: call: 1, field: 2"),
          testing::Eq("          functions: plus: 1"),
          testing::Eq("          projections: 1 out of 1"),
          testing::Eq("      - PROJECT [2]: 2 fields: a BIGINT, b BIGINT"),
          testing::Eq( "            expressions: call: 1, constant: 1, field: 2"),
          testing::Eq("            functions: plus: 1"),
          testing::Eq("            constants: BIGINT: 1"),
          testing::Eq("            projections: 1 out of 2"),
          testing::Eq("        - FILTER [1]: 1 fields: a BIGINT"),
          testing::Eq("              predicate: gt(a, 10)"),
          testing::Eq("              expressions: call: 1, constant: 1, field: 1"),
          testing::Eq("              functions: gt: 1"),
          testing::Eq("              constants: BIGINT: 1"),
          testing::Eq("          - VALUES [0]: 1 fields: a BIGINT"),
          testing::Eq("                rows: 1"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- LIMIT [5]: 1 fields"),
          testing::Eq("  - SORT [4]: 1 fields"),
          testing::Eq("    - FILTER [1]: 1 fields"),
          testing::Eq("      - VALUES [0]: 1 fields"),
          testing::Eq("")));

  // Empty variant vector - zero rows:
  plan = makePlanBuilder()
             .emptyValues(ROW({"a", "b"}, {BIGINT(), REAL()}))
             .build();
  lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Values: 0 rows -> ROW<a:BIGINT,b:REAL>"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 2 fields: a BIGINT, b REAL"),
          testing::Eq("      rows: 0"),
          testing::Eq("")));

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 2 fields"), testing::Eq("")));
}

TEST_F(PlanPrinterTest, observe) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test", {"a", "b"})
                  .observe("stats", {"sum(a) AS total"}, {"total AS t"})
                  .build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::Eq(
              "- Observe: stats: t := total from total := sum(a) -> ROW<a:BIGINT,b:DOUBLE>"),
          testing::StartsWith("  - TableScan: test.\"default\".\"test\""),
          testing::Eq("")));

  EXPECT_THAT(
      toSummaryLines(plan),
      testing::ElementsAre(
          testing::Eq("- OBSERVE [1]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("      observe: stats: t := total from total := sum(a)"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, tablesample) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test", {"a", "b"})
                  .sample(10, SampleNode::SampleMethod::kBernoulli)
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Sample: BERNOULLI: 10"),
          testing::StartsWith("  - TableScan: test.\"default\".\"test\""),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- SAMPLE [1]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("      sample: BERNOULLI 10"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- SAMPLE [1]: 2 fields"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, inList) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test", {"a", "b"})
                  .filter("a IN (1, 5)")
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Filter: IN_ARRAY(a, [1,5])"),
          testing::StartsWith("  - TableScan: test.\"default\".\"test\""),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- FILTER [1]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("      predicate: IN_ARRAY(a, [1,5])"),
          testing::Eq("      expressions: IN_ARRAY: 1, constant: 1, field: 1"),
          testing::Eq("      constants: ARRAY: 1"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- FILTER [1]: 2 fields"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, tableScan) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test", {"a", "b"})
                  .with({"cast(a as double) * b as c"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    b := b"),
          testing::StartsWith("    c := multiply(CAST(a AS DOUBLE), b)"),
          testing::StartsWith("  - TableScan"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- PROJECT [1]: 3 fields: a BIGINT, b DOUBLE, c DOUBLE"),
          testing::Eq("      expressions: CAST: 1, call: 1, field: 4"),
          testing::Eq("      functions: multiply: 1"),
          testing::Eq("      projections: 1 out of 3"),
          testing::Eq("  - TABLE_SCAN [0]: 2 fields: a BIGINT, b DOUBLE"),
          testing::Eq("        table: \"default\".\"test\""),
          testing::Eq("        connector: test"),
          testing::Eq("")));

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- TABLE_SCAN [0]: 2 fields"),
          testing::Eq("      table: \"default\".\"test\""),
          testing::Eq("      connector: test"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, aggregate) {
  auto rowType = ROW({"a", "b"}, {INTEGER(), INTEGER()});
  std::vector<Variant> data{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
      Variant::row({2, 21}),
      Variant::row({3, 30}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {"a"}, {"sum(b) as total", "avg(b) as mean", "min(b + 1::int)"})
          .with({"total + 1", "mean * 0.3"})
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    total := total"),
          testing::StartsWith("    mean := mean"),
          testing::StartsWith("    min := min"),
          testing::StartsWith("    expr := plus(total, 1)"),
          testing::StartsWith("    expr_0 := multiply(mean, 0.3)"),
          testing::StartsWith("  - Aggregate"),
          testing::StartsWith("      total := sum(b)"),
          testing::StartsWith("      mean := avg(b)"),
          testing::StartsWith("      min := min(plus(b, "),
          testing::StartsWith("    - Values"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [2]: 6 fields: a INTEGER, total BIGINT, mean DOUBLE, min INTEGER, expr BIGINT, ..."),
          testing::Eq("      expressions: call: 2, constant: 2, field: 6"),
          testing::Eq("      functions: multiply: 1, plus: 1"),
          testing::Eq("      constants: BIGINT: 1, DOUBLE: 1"),
          testing::Eq("      projections: 2 out of 6"),
          testing::Eq("  - AGGREGATE [1]: 4 fields: a INTEGER, total BIGINT, mean DOUBLE, min INTEGER"),
          testing::Eq("    - VALUES [0]: 2 fields: a INTEGER, b INTEGER"),
          testing::Eq("          rows: 4"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- AGGREGATE [1]: 4 fields"),
          testing::Eq("  - VALUES [0]: 2 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, distinctAgg) {
  auto rowType = ROW({"a", "b"}, {INTEGER(), INTEGER()});
  std::vector<Variant> data{
      Variant::row({1, 10}),
      Variant::row({1, 10}),
      Variant::row({2, 20}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate({"a"}, {"sum(distinct b) as distinct_sum"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Aggregate"),
          testing::StartsWith("    distinct_sum := sum(DISTINCT b)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, sortedAgg) {
  auto rowType = ROW({"a", "b", "c"}, {INTEGER(), INTEGER(), INTEGER()});
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
      Variant::row({1, 20, 200}),
      Variant::row({2, 30, 300}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .aggregate({"a"}, {"array_agg(b order by c desc) as ordered_array"})
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Aggregate"),
          testing::StartsWith(
              "    ordered_array := array_agg(b ORDER BY c DESC"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, maskedAgg) {
  auto rowType = ROW({"a", "b", "d"}, {INTEGER(), INTEGER(), BOOLEAN()});
  std::vector<Variant> data{
      Variant::row({1, 10, true}),
      Variant::row({1, 20, false}),
      Variant::row({2, 30, true}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate({"a"}, {"sum(b) filter (where d) as filtered_sum"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Aggregate"),
          testing::StartsWith("    filtered_sum := sum(b) FILTER (WHERE d)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, distinctSortedMaskedAgg) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {INTEGER(), INTEGER(), INTEGER(), BOOLEAN()});
  std::vector<Variant> data{
      Variant::row({1, 10, 100, true}),
      Variant::row({1, 10, 200, true}),
      Variant::row({1, 20, 300, false}),
      Variant::row({2, 30, 400, true}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {"a"},
              {"array_agg(distinct b order by b desc) filter (where d) as complex_agg"})
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Aggregate"),
          testing::StartsWith(
              "    complex_agg := array_agg(DISTINCT b ORDER BY b DESC NULLS LAST) FILTER (WHERE d)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, aggregateGroupingSets) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
      Variant::row({2, 20, 200}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {{"a", "b"}, {"a"}, {}}, {"sum(c) as total"}, "$grouping_set_id")
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith(
              "- Aggregate(a, b) GROUPING SETS [(a, b), (a), ()]"),
          testing::StartsWith("    total := sum(c)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, groupingSetsDistinctAgg) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
      Variant::row({1, 10, 100}),
      Variant::row({2, 20, 200}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate(
                      {{"a", "b"}, {"a"}, {}},
                      {"sum(distinct c) as distinct_sum"},
                      "$grouping_set_id")
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith(
              "- Aggregate(a, b) GROUPING SETS [(a, b), (a), ()]"),
          testing::StartsWith("    distinct_sum := sum(DISTINCT c)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, groupingSetsSortedAgg) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
      Variant::row({1, 20, 200}),
      Variant::row({2, 30, 300}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate(
                      {{"a"}, {}},
                      {"array_agg(b order by c desc) as ordered_array"},
                      "$grouping_set_id")
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Aggregate(a) GROUPING SETS [(a), ()]"),
          testing::StartsWith(
              "    ordered_array := array_agg(b ORDER BY c DESC"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, groupingSetsMaskedAgg) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {INTEGER(), INTEGER(), INTEGER(), BOOLEAN()});
  std::vector<Variant> data{
      Variant::row({1, 10, 100, true}),
      Variant::row({1, 20, 200, false}),
      Variant::row({2, 30, 300, true}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate(
                      {{"a", "b"}, {"a"}, {}},
                      {"sum(c) filter (where d) as filtered_sum"},
                      "$grouping_set_id")
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith(
              "- Aggregate(a, b) GROUPING SETS [(a, b), (a), ()]"),
          testing::StartsWith("    filtered_sum := sum(c) FILTER (WHERE d)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, groupingSetsDistinctSortedMaskedAgg) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {INTEGER(), INTEGER(), INTEGER(), BOOLEAN()});
  std::vector<Variant> data{
      Variant::row({1, 10, 100, true}),
      Variant::row({1, 10, 200, true}),
      Variant::row({1, 20, 300, false}),
      Variant::row({2, 30, 400, true}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {{"a", "b"}, {"a"}, {}},
              {"array_agg(distinct b order by b desc) filter (where d) as complex_agg"},
              "$grouping_set_id")
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith(
              "- Aggregate(a, b) GROUPING SETS [(a, b), (a), ()]"),
          testing::StartsWith(
              "    complex_agg := array_agg(DISTINCT b ORDER BY b DESC NULLS LAST) FILTER (WHERE d)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, window) {
  auto rowType = ROW({"a", "b"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
      Variant::row({3, 30}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .with({"row_number() over (order by a) as rn"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    b := b"),
          testing::StartsWith("    rn := row_number() OVER ("),
          testing::StartsWith("  - Values"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq(
              "- PROJECT [1]: 3 fields: a INTEGER, b INTEGER, rn BIGINT"),
          testing::Eq("      expressions: field: 3, window: 1"),
          testing::Eq("      functions: row_number: 1"),
          testing::Eq("      projections: 1 out of 3"),
          testing::Eq("  - VALUES [0]: 2 fields: a INTEGER, b INTEGER"),
          testing::Eq("        rows: 3"),
          testing::Eq("")));

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 2 fields"), testing::Eq("")));
}

TEST_F(PlanPrinterTest, windowWithPartitionBy) {
  auto rowType = ROW({"a", "b"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10}),
      Variant::row({1, 20}),
      Variant::row({2, 30}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .with({"row_number() over (partition by a order by b desc) as rn"})
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    b := b"),
          testing::StartsWith(
              "    rn := row_number() OVER (PARTITION BY a ORDER BY b DESC"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq(
              "- PROJECT [1]: 3 fields: a INTEGER, b INTEGER, rn BIGINT"),
          testing::Eq("      expressions: field: 4, window: 1"),
          testing::Eq("      functions: row_number: 1"),
          testing::Eq("      projections: 1 out of 3"),
          testing::Eq("  - VALUES [0]: 2 fields: a INTEGER, b INTEGER"),
          testing::Eq("        rows: 3"),
          testing::Eq("")));

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 2 fields"), testing::Eq("")));
}

TEST_F(PlanPrinterTest, unnest) {
  {
    auto plan = makePlanBuilder().unnest({"array[1, 2, 3]"}).build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::Eq("- Unnest: -> ROW<e:BIGINT>"),
            testing::Eq("    [e] := [1,2,3]"),
            testing::Eq("  - Values: 1 rows -> ROW<>"),
            testing::Eq("")));
  }

  {
    auto plan = makePlanBuilder()
                    .unnest({Lit(Variant::array({1, 2, 3})).unnestAs("x")})
                    .with({"x + 1::int"})
                    .build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::StartsWith("- Project:"),
            testing::StartsWith("    x := x"),
            testing::StartsWith("    expr := plus(x, CAST(1 AS INTEGER))"),
            testing::Eq("  - Unnest: -> ROW<x:INTEGER>"),
            testing::Eq("      [x] := [1,2,3]"),
            testing::Eq("    - Values: 1 rows -> ROW<>"),
            testing::Eq("")));
  }

  {
    auto plan = makePlanBuilder()
                    .unnest({"map(array[1, 2, 3], array[10, 20, 30])"})
                    .build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::Eq("- Unnest: -> ROW<k:BIGINT,v:BIGINT>"),
            testing::Eq(
                "    [k, v] := [{\"key\":1,\"value\":10},{\"key\":2,\"value\":20},{\"key\":3,\"value\":30}]"),
            testing::Eq("  - Values: 1 rows -> ROW<>"),
            testing::Eq("")));
  }

  {
    auto context = DuckSql::context();
    context.coercer = &velox::TypeCoercer::defaults();
    auto plan =
        PlanBuilder(context)
            .unnest({DuckSql::parse("map(array[1, 2, 3], array[10, 20, 30])")
                         .unnestAs("x", "y")})
            .project({"x + y"})
            .build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::StartsWith("- Project:"),
            testing::StartsWith("    expr := plus(x, y)"),
            testing::Eq("  - Unnest: -> ROW<x:BIGINT,y:BIGINT>"),
            testing::Eq(
                "      [x, y] := [{\"key\":1,\"value\":10},{\"key\":2,\"value\":20},{\"key\":3,\"value\":30}]"),
            testing::Eq("    - Values: 1 rows -> ROW<>"),
            testing::Eq("")));
  }

  {
    context_.coercer = &velox::TypeCoercer::defaults();
    auto plan =
        PlanBuilder(context_)
            .tableScan("test", {"a", "d", "e"})
            .unnest({Col("d").unnestAs("x"), Col("e").unnestAs("y", "z")})
            .project({"a + x", "x + y", "z"})
            .build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::StartsWith("- Project:"),
            testing::StartsWith("    expr := plus(a, x)"),
            testing::StartsWith("    expr_0 := plus(x, CAST(y AS BIGINT))"),
            testing::StartsWith("    z := z"),
            testing::StartsWith("  - Unnest:"),
            testing::StartsWith("      [x] := d"),
            testing::StartsWith("      [y, z] := e"),
            testing::StartsWith("    - TableScan: test.\"default\".\"test\""),
            testing::Eq("")));
  }
}

TEST_F(PlanPrinterTest, sort) {
  auto type = ROW({"a", "b"}, {INTEGER(), DOUBLE()});

  std::vector<Variant> data{
      Variant::row({1, 1.2}),
      Variant::row({2, 3.4}),
  };

  auto plan = makePlanBuilder()
                  .values(type, data)
                  .sort({
                      SortKey(Col("a"), DESC),
                      SortKey(Col("b"), DESC_NULLS_FIRST),
                  })
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Sort: a DESC NULLS LAST, b DESC NULLS FIRS"),
          testing::StartsWith("  - Values: 2 rows"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, union) {
  auto type = ROW({"a", "b"}, {INTEGER(), DOUBLE()});

  std::vector<Variant> data1{
      Variant::row({1, 1.1}),
      Variant::row({2, 2.2}),
  };

  std::vector<Variant> data2{
      Variant::row({3, 3.3}),
      Variant::row({4, 4.4}),
  };

  auto context = DuckSql::context();
  auto plan = PlanBuilder(context)
                  .values(type, data1)
                  .unionAll(PlanBuilder(context).values(type, data2))
                  .with({"a::double + b"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    b := b"),
          testing::StartsWith("    expr := plus(CAST(a AS DOUBLE), b)"),
          testing::StartsWith("  - UNION ALL"),
          testing::StartsWith("    - Values"),
          testing::StartsWith("    - Values"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [3]: 3 fields: a INTEGER, b DOUBLE, expr DOUBLE"),
          testing::Eq("      expressions: CAST: 1, call: 1, field: 4"),
          testing::Eq("      functions: plus: 1"),
          testing::Eq("      projections: 1 out of 3"),
          testing::Eq("  - UNION ALL [2]: 2 fields: a INTEGER, b DOUBLE"),
          testing::Eq("    - VALUES [0]: 2 fields: a INTEGER, b DOUBLE"),
          testing::Eq("          rows: 2"),
          testing::Eq("    - VALUES [1]: 2 fields: a_0 INTEGER, b_1 DOUBLE"),
          testing::Eq("          rows: 2"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- UNION ALL [2]: 2 fields"),
          testing::Eq("  - VALUES [0]: 2 fields"),
          testing::Eq("  - VALUES [1]: 2 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, subquery) {
  std::vector<Variant> data{
      Variant::row({1}),
      Variant::row({2}),
      Variant::row({3}),
  };

  std::vector<Variant> lookup{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
  };

  auto context = DuckSql::context();
  context.standardFunctionNames =
      &::axiom::sql::presto::PrestoStandardFunctions::names();

  // Subquery in a project.
  PlanBuilder::Scope scope;
  auto plan =
      PlanBuilder(context)
          .values(ROW("a", INTEGER()), data)
          .as("l")
          .captureScope(scope)
          .with({
              Col("a") + 1,
              Subquery(
                  PlanBuilder(
                      context, /*allowAmbiguousOutputNames=*/false, scope)
                      .values(ROW({"a", "b"}, {INTEGER(), INTEGER()}), lookup)
                      .as("r")
                      .filter("l.a = r.a")
                      .aggregate({}, {"sum(b)"})
                      .build()),
          })
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project:"),
          testing::StartsWith("    a := a"),
          testing::StartsWith("    expr := expr"),
          testing::StartsWith("    sum := sum_1"),
          testing::StartsWith("  - Project:"),
          testing::StartsWith("      a := a"),
          testing::StartsWith("      expr := plus(a, 1)"),
          testing::StartsWith("      sum_1 := subquery"),
          testing::StartsWith("    - Values: 3 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [5]: 3 fields: a INTEGER, expr INTEGER, sum BIGINT"),
          testing::Eq("      expressions: field: 3"),
          testing::Eq("  - PROJECT [4]: 3 fields: a INTEGER, expr INTEGER, sum_1 BIGINT"),
          testing::Eq("        expressions: aggregate: 1, call: 2, constant: 1, field: 5, subquery: 1"),
          testing::Eq("        functions: eq: 1, plus: 1, sum: 1"),
          testing::Eq("        constants: INTEGER: 1"),
          testing::Eq("        projections: 2 out of 3"),
          testing::Eq("    - VALUES [0]: 1 fields: a INTEGER"),
          testing::Eq("          rows: 3"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 1 fields"), testing::Eq("")));

  // Subquery in a filter.
  context = DuckSql::context();
  context.standardFunctionNames =
      &::axiom::sql::presto::PrestoStandardFunctions::names();
  plan =
      PlanBuilder(context)
          .values(ROW("a", INTEGER()), data)
          .as("l")
          .captureScope(scope)
          .filter(
              Col("a") >
              Subquery(
                  PlanBuilder(
                      context, /*allowAmbiguousOutputNames=*/false, scope)
                      .values(ROW({"a", "b"}, {INTEGER(), INTEGER()}), lookup)
                      .as("r")
                      .filter("l.a = r.a")
                      .aggregate({}, {"max(b)"})
                      .build()))
          .build();

  lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Filter: gt(a, subquery"),
          testing::StartsWith("  - Values: 3 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields: a INTEGER"),
          testing::Eq("      predicate: gt(a, subquery(- Aggregate() -> ROW<max:INTEGER>  ..."),
          testing::Eq("      expressions: aggregate: 1, call: 2, field: 4, subquery: 1"),
          testing::Eq("      functions: eq: 1, gt: 1, max: 1"),
          testing::Eq("  - VALUES [0]: 1 fields: a INTEGER"),
          testing::Eq("        rows: 3"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields"),
          testing::Eq("  - VALUES [0]: 1 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, inSubquery) {
  std::vector<Variant> data{
      Variant::row({1}),
      Variant::row({2}),
      Variant::row({3}),
  };

  std::vector<Variant> lookup{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
  };

  PlanBuilder::Scope scope;
  // In subquery
  auto context = DuckSql::context();
  auto plan =
      PlanBuilder(context)
          .values(ROW("a", INTEGER()), data)
          .as("l")
          .captureScope(scope)
          .filter(In(
              Col("a"),
              Subquery(
                  PlanBuilder(
                      context, /*allowAmbiguousOutputNames=*/false, scope)
                      .values(ROW({"a", "b"}, {INTEGER(), INTEGER()}), lookup)
                      .as("r")
                      .filter("l.a = r.a")
                      .project({"b"})
                      .build())))
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Filter: IN(a, subquery"),
          testing::StartsWith("  - Values: 3 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields: a INTEGER"),
          testing::Eq("      predicate: IN(a, subquery(- Project: -> ROW<b:INTEGER>     b ..."),
          testing::Eq("      expressions: IN: 1, call: 1, field: 4, subquery: 1"),
          testing::Eq("      functions: eq: 1"),
          testing::Eq("  - VALUES [0]: 1 fields: a INTEGER"),
          testing::Eq("        rows: 3"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields"),
          testing::Eq("  - VALUES [0]: 1 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, existsSubquery) {
  std::vector<Variant> data{
      Variant::row({1}),
      Variant::row({2}),
      Variant::row({3}),
  };

  std::vector<Variant> lookup{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
  };

  PlanBuilder::Scope scope;
  // Exists subquery
  auto context = DuckSql::context();
  auto plan =
      PlanBuilder(context)
          .values(ROW("a", INTEGER()), data)
          .as("l")
          .captureScope(scope)
          .filter(Exists(Subquery(
              PlanBuilder(context, /*allowAmbiguousOutputNames=*/false, scope)
                  .values(ROW({"a", "b"}, {INTEGER(), INTEGER()}), lookup)
                  .as("r")
                  .filter("l.a = r.a")
                  .build())))
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Filter: EXISTS(subquery"),
          testing::StartsWith("  - Values: 3 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields: a INTEGER"),
          testing::Eq("      predicate: EXISTS(subquery(- Project: -> ROW<a:INTEGER,b:INTE..."),
          testing::Eq("      expressions: EXISTS: 1, call: 1, field: 4, subquery: 1"),
          testing::Eq("      functions: eq: 1"),
          testing::Eq("  - VALUES [0]: 1 fields: a INTEGER"),
          testing::Eq("        rows: 3"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- FILTER [4]: 1 fields"),
          testing::Eq("  - VALUES [0]: 1 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, join) {
  auto leftType = ROW({"key", "v"}, {INTEGER(), INTEGER()});
  std::vector<Variant> leftData{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
      Variant::row({2, 21}),
      Variant::row({3, 30}),
  };

  auto rightType = ROW({"key", "w"}, {INTEGER(), INTEGER()});
  std::vector<Variant> rightData{
      Variant::row({1, 11}),
      Variant::row({2, 22}),
  };

  auto context = DuckSql::context();
  auto plan = PlanBuilder(context)
                  .values(leftType, leftData)
                  .as("l")
                  .leftJoin(
                      PlanBuilder(context).values(rightType, rightData).as("r"),
                      "l.key = r.key")
                  .with({"l.v + r.w as z"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    key := key"),
          testing::StartsWith("    v := v"),
          testing::StartsWith("    key_0 := key_0"),
          testing::StartsWith("    w := w"),
          testing::StartsWith("    z := plus(v, w)"),
          testing::StartsWith("  - Join LEFT: eq(key, key_0)"),
          testing::StartsWith("    - Values: 4 rows"),
          testing::StartsWith("    - Values: 2 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [3]: 5 fields: key INTEGER, v INTEGER, key_0 INTEGER, w INTEGER, z INTEGER"),
          testing::Eq("      expressions: call: 1, field: 6"),
          testing::Eq("      functions: plus: 1"),
          testing::Eq("      projections: 1 out of 5"),
          testing::Eq("  - JOIN LEFT [2]: 4 fields: key INTEGER, v INTEGER, key_0 INTEGER, w INTEGER"),
          testing::Eq("        condition: eq(key, key_0)"),
          testing::Eq("    - VALUES [0]: 2 fields: key INTEGER, v INTEGER"),
          testing::Eq("          rows: 4"),
          testing::Eq("    - VALUES [1]: 2 fields: key_0 INTEGER, w INTEGER"),
          testing::Eq("          rows: 2"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- JOIN LEFT [2]: 4 fields"),
          testing::Eq("  - VALUES [0]: 2 fields"),
          testing::Eq("  - VALUES [1]: 2 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, vectorSearch) {
  auto context = DuckSql::context();
  auto plan =
      PlanBuilder(context)
          .emptyValues(
              ROW({{"a", BIGINT()}, {"b", ARRAY(REAL())}, {"c", VARCHAR()}}))
          .vectorSearch(
              PlanBuilder(context).emptyValues(
                  ROW({{"d", VARCHAR()}, {"e", ARRAY(REAL())}})),
              "c = d",
              JoinType::kLeft,
              {.probeEmbedding = "b",
               .buildEmbedding = "e",
               .k = 2,
               .scoreName = "score",
               .hints = {{"num_probes", "4"}, {"ivf.nprobe", "4"}}})
          .build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::Eq(
              "- VectorSearch LEFT: eq(c, d), nearest e to b, cosine, k = 2, "
              "num_probes = 4, ivf.nprobe = 4 -> ROW<a:BIGINT,b:ARRAY<REAL>,"
              "c:VARCHAR,d:VARCHAR,e:ARRAY<REAL>,score:REAL>"),
          testing::StartsWith("  - Values: 0 rows"),
          testing::StartsWith("  - Values: 0 rows"),
          testing::Eq("")));

  EXPECT_THAT(
      toSkeletonLines(plan),
      testing::ElementsAre(
          testing::Eq("- VECTOR_SEARCH LEFT [2]: 6 fields"),
          testing::Eq("  - VALUES [0]: 3 fields"),
          testing::Eq("  - VALUES [1]: 2 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, crossJoin) {
  auto leftType = ROW({"key", "v"}, {INTEGER(), INTEGER()});
  std::vector<Variant> leftData{
      Variant::row({1, 10}),
      Variant::row({2, 20}),
      Variant::row({3, 30}),
  };

  auto rightType = ROW({"key", "w"}, {INTEGER(), INTEGER()});
  std::vector<Variant> rightData{
      Variant::row({1, 11}),
      Variant::row({2, 22}),
  };

  auto context = DuckSql::context();
  auto plan =
      PlanBuilder(context)
          .values(leftType, leftData)
          .as("l")
          .innerJoin(
              PlanBuilder(context).values(rightType, rightData).as("r"), "")
          .with({"l.v + r.w as z"})
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    key := key"),
          testing::StartsWith("    v := v"),
          testing::StartsWith("    key_0 := key_0"),
          testing::StartsWith("    w := w"),
          testing::StartsWith("    z := plus(v, w)"),
          testing::StartsWith("  - Join INNER:"), // Condition is empty
          testing::StartsWith("    - Values: 3 rows"),
          testing::StartsWith("    - Values: 2 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [3]: 5 fields: key INTEGER, v INTEGER, key_0 INTEGER, w INTEGER, z INTEGER"),
          testing::Eq("      expressions: call: 1, field: 6"),
          testing::Eq("      functions: plus: 1"),
          testing::Eq("      projections: 1 out of 5"),
          testing::Eq("  - JOIN INNER [2]: 4 fields: key INTEGER, v INTEGER, key_0 INTEGER, w INTEGER"),
          testing::Eq("    - VALUES [0]: 2 fields: key INTEGER, v INTEGER"),
          testing::Eq("          rows: 3"),
          testing::Eq("    - VALUES [1]: 2 fields: key_0 INTEGER, w INTEGER"),
          testing::Eq("          rows: 2"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- JOIN INNER [2]: 4 fields"),
          testing::Eq("  - VALUES [0]: 2 fields"),
          testing::Eq("  - VALUES [1]: 2 fields"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, specialForms) {
  auto rowType =
      ROW({"a", "b", "c"},
          {INTEGER(), INTEGER(), ROW({"x", "y"}, {BOOLEAN(), REAL()})});
  std::vector<Variant> data{
      Variant::row({1, 10, Variant::row({true, 0.1f})}),
      Variant::row({2, 20, Variant::row({true, 0.2f})}),
      Variant::row({2, 21, Variant::row({true, 0.21f})}),
      Variant::row({3, 30, Variant::row({true, 0.3f})}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .map({
              "a > b AND b > 10::int as a",
              "a < b OR b > 0::int as b",
              "cast(a as double) * 1.2",
              "try_cast(a / b as varchar)",
              "try(a / b)",
              "c.x",
              "coalesce(a, b, 33::int) as c",
              "if(a > b, a, b)",
              "case a when 1::int then 'a' when 2::int then 'b' else 'c' end",
              "c[2]",
          })
          .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    a := a_0"),
          testing::StartsWith("    b := b_1"),
          testing::StartsWith("    expr "),
          testing::StartsWith("    expr_2 "),
          testing::StartsWith("    expr_3 "),
          testing::StartsWith("    expr_4 "),
          testing::StartsWith("    c := c_5"),
          testing::StartsWith("    expr_6 "),
          testing::StartsWith("    expr_7 "),
          testing::StartsWith("    expr_8 "),
          testing::StartsWith("  - Project"),
          testing::StartsWith("      a_0 := AND"),
          testing::StartsWith("      b_1 := OR"),
          testing::StartsWith("      expr := multiply(CAST("),
          testing::StartsWith("      expr_2 := TRY_CAST"),
          testing::StartsWith("      expr_3 := TRY"),
          testing::StartsWith("      expr_4 := DEREFERENCE(c, x)"),
          testing::StartsWith("      c_5 := COALESCE"),
          testing::StartsWith("      expr_6 := IF"),
          testing::StartsWith("      expr_7 := CASE("),
          testing::StartsWith("      expr_8 := DEREFERENCE(c, 1)"),
          testing::StartsWith("    - Values: 4 rows"),
          testing::Eq("")));

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [2]: 10 fields: a BOOLEAN, b BOOLEAN, expr DOUBLE, expr_2 VARCHAR, expr_3 INTEGER, ..."),
          testing::Eq("      expressions: field: 10"),
          testing::Eq("  - PROJECT [1]: 10 fields: a_0 BOOLEAN, b_1 BOOLEAN, expr DOUBLE, expr_2 VARCHAR, expr_3 INTEGER, ..."),
          testing::Eq("        expressions: AND: 1, CASE: 1, CAST: 6, COALESCE: 1, DEREFERENCE: 2, IF: 1, OR: 1, TRY: 1, TRY_CAST: 1, call: 8, constant: 11, field: 20"),
          testing::Eq("        functions: divide: 2, gt: 4, lt: 1, multiply: 1"),
          testing::Eq("        constants: BIGINT: 5, DOUBLE: 1, INTEGER: 1, VARCHAR: 4"),
          testing::Eq("        projections: 8 out of 10"),
          testing::Eq("        dereferences: 2 out of 10"),
          testing::Eq("    - VALUES [0]: 3 fields: a INTEGER, b INTEGER, c ROW(2)"),
          testing::Eq("          rows: 4"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSummaryLines(
      plan, {.project = {.maxProjections = 3, .maxDereferences = 1}});

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [2]: 10 fields: a BOOLEAN, b BOOLEAN, expr DOUBLE, expr_2 VARCHAR, expr_3 INTEGER, ..."),
          testing::Eq("      expressions: field: 10"),
          testing::Eq("  - PROJECT [1]: 10 fields: a_0 BOOLEAN, b_1 BOOLEAN, expr DOUBLE, expr_2 VARCHAR, expr_3 INTEGER, ..."),
          testing::Eq("        expressions: AND: 1, CASE: 1, CAST: 6, COALESCE: 1, DEREFERENCE: 2, IF: 1, OR: 1, TRY: 1, TRY_CAST: 1, call: 8, constant: 11, field: 20"),
          testing::Eq("        functions: divide: 2, gt: 4, lt: 1, multiply: 1"),
          testing::Eq("        constants: BIGINT: 5, DOUBLE: 1, INTEGER: 1, VARCHAR: 4"),
          testing::Eq("        projections: 8 out of 10"),
          testing::Eq( "          a_0: AND(gt(a, b), gt(b, CAST(10 AS INTEGER)))"),
          testing::Eq("          b_1: OR(lt(a, b), gt(b, CAST(0 AS INTEGER)))"),
          testing::Eq("          expr: multiply(CAST(a AS DOUBLE), 1.2)"),
          testing::Eq("          ... 5 more"),
          testing::Eq("        dereferences: 2 out of 10"),
          testing::Eq("          expr_4: DEREFERENCE(c, x)"),
          testing::Eq("          ... 1 more"),
          testing::Eq("    - VALUES [0]: 3 fields: a INTEGER, b INTEGER, c ROW(2)"),
          testing::Eq("          rows: 4"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 3 fields"), testing::Eq("")));
}

TEST_F(PlanPrinterTest, lambda) {
  auto rowType = ROW({"a", "b"}, {BIGINT(), BIGINT()});
  std::vector<Variant> data{
      Variant::row({1LL, 10LL}),
      Variant::row({2LL, 20LL}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .map({"filter(sequence(1::bigint, a), x -> (x > b))"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    expr := filter(sequence(CAST(1 AS BIGINT), a), x -> gt(x, b))"),
          testing::StartsWith("  - Values"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSummaryLines(plan);

  EXPECT_THAT(
      lines,
      // clang-format off
      testing::ElementsAre(
          testing::Eq("- PROJECT [1]: 1 fields: expr ARRAY"),
          testing::Eq("      expressions: CAST: 1, call: 3, constant: 1, field: 3, lambda: 1"),
          testing::Eq("      functions: filter: 1, gt: 1, sequence: 1"),
          testing::Eq("      constants: BIGINT: 1"),
          testing::Eq("      projections: 1 out of 1"),
          testing::Eq("  - VALUES [0]: 2 fields: a BIGINT, b BIGINT"),
          testing::Eq("        rows: 2"),
          testing::Eq(""))
      // clang-format on
  );

  lines = toSkeletonLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::Eq("- VALUES [0]: 2 fields"), testing::Eq("")));
}

TEST_F(PlanPrinterTest, coercions) {
  auto rowType = ROW({"a", "b"}, {INTEGER(), BIGINT()});
  std::vector<Variant> data{
      Variant::row({1, 10LL}),
      Variant::row({2, 20LL}),
  };

  auto context = DuckSql::context();
  context.coercer = &velox::TypeCoercer::defaults();
  auto plan = PlanBuilder(context)
                  .values(rowType, data)
                  .map({"a * 0.5", "a + b"})
                  .build();

  auto lines = toLines(plan);

  EXPECT_THAT(
      lines,
      testing::ElementsAre(
          testing::StartsWith("- Project"),
          testing::StartsWith("    expr := multiply(CAST(a AS DOUBLE), 0.5)"),
          testing::StartsWith("    expr_0 := plus(CAST(a AS BIGINT), b)"),
          testing::StartsWith("  - Values"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, tableWrite) {
  for (const auto& [expectedKind, actualKind] : {
           std::pair{"CREATE", WriteKind::kCreate},
           {"INSERT", WriteKind::kInsert},
           {"UPDATE", WriteKind::kUpdate},
           {"VECTOR_INDEX_REFRESH", WriteKind::kVectorIndexRefresh},
       }) {
    SCOPED_TRACE(
        fmt::format("TableWrite kind: {}, {}", expectedKind, actualKind));

    if (actualKind != WriteKind::kCreate) {
      connector_->addTable(
          "output_table", ROW({"col_a", "col_b"}, {BIGINT(), VARCHAR()}));
    }

    SCOPE_EXIT {
      connector_->dropTableIfExists(
          {std::string(kDefaultSchema), "output_table"});
    };

    PlanBuilder::Context context{DuckSql::context(
        std::string(kTestConnectorId), std::string(kDefaultSchema))};
    context.connectorContext = context_.connectorContext;
    auto plan = PlanBuilder(context)
                    .tableScan("test", {"a", "b"})
                    .tableWrite(
                        "output_table",
                        actualKind,
                        {"col_a", "col_b"},
                        {"a", "cast(b as varchar)"})
                    .build();

    auto lines = toLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::StartsWith(fmt::format("- TableWrite {}", expectedKind)),
            testing::StartsWith("    col_a := a"),
            testing::StartsWith("    col_b := CAST(b AS VARCHAR)"),
            testing::StartsWith("  - TableScan"),
            testing::Eq("")));

    lines = toSummaryLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::Eq(
                fmt::format(
                    "- TABLE_WRITE {} [1]: 1 fields: rows BIGINT",
                    expectedKind)),
            testing::Eq("      table: \"default\".\"output_table\""),
            testing::Eq("      connector: test"),
            testing::Eq("      columns: 2"),
            testing::Eq("      expressions: CAST: 1, field: 2"),
            testing::Eq("  - TABLE_SCAN [0]: 2 fields: a BIGINT, b DOUBLE"),
            testing::Eq("        table: \"default\".\"test\""),
            testing::Eq("        connector: test"),
            testing::Eq("")));

    lines = toSkeletonLines(plan);

    EXPECT_THAT(
        lines,
        testing::ElementsAre(
            testing::Eq(
                fmt::format("- TABLE_WRITE {} [1]: 1 fields", expectedKind)),
            testing::Eq("  - TABLE_SCAN [0]: 2 fields"),
            testing::Eq("        table: \"default\".\"test\""),
            testing::Eq("        connector: test"),
            testing::Eq("")));
  }
}

TEST_F(PlanPrinterTest, tableWriteDelete) {
  connector_->addTable("events", ROW({"a", "ds"}, {BIGINT(), VARCHAR()}));

  SCOPE_EXIT {
    connector_->dropTableIfExists({std::string(kDefaultSchema), "events"});
  };

  auto plan = PlanBuilder(context_)
                  .tableScan("events", {"a", "ds"})
                  .filter("ds = '2026-01-01'")
                  .tableDelete("events")
                  .build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::StartsWith("- TableWrite DELETE"),
          testing::StartsWith("  - Filter: eq(ds, 2026-01-01)"),
          testing::StartsWith("    - TableScan"),
          testing::Eq("")));

  EXPECT_THAT(
      toSummaryLines(plan),
      testing::ElementsAre(
          testing::Eq("- TABLE_WRITE DELETE [2]: 1 fields: rows BIGINT"),
          testing::Eq("      table: \"default\".\"events\""),
          testing::Eq("      connector: test"),
          testing::Eq("  - FILTER [1]: 2 fields: a BIGINT, ds VARCHAR"),
          testing::Eq("        predicate: eq(ds, 2026-01-01)"),
          testing::Eq("        expressions: call: 1, constant: 1, field: 1"),
          testing::Eq("        functions: eq: 1"),
          testing::Eq("        constants: VARCHAR: 1"),
          testing::Eq("    - TABLE_SCAN [0]: 2 fields: a BIGINT, ds VARCHAR"),
          testing::Eq("          table: \"default\".\"events\""),
          testing::Eq("          connector: test"),
          testing::Eq("")));

  EXPECT_THAT(
      toSkeletonLines(plan),
      testing::ElementsAre(
          testing::Eq("- TABLE_WRITE DELETE [2]: 1 fields"),
          testing::Eq("  - FILTER [1]: 2 fields"),
          testing::Eq("    - TABLE_SCAN [0]: 2 fields"),
          testing::Eq("          table: \"default\".\"events\""),
          testing::Eq("          connector: test"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, fixedPointCounter) {
  // WITH RECURSIVE t(n) AS (
  //   SELECT 1
  //   UNION ALL
  //   SELECT n + 1 FROM t
  // )
  auto rowType = ROW("n", BIGINT());
  auto context = DuckSql::context();

  auto anchor = PlanBuilder(context).values(
      rowType, std::vector<Variant>{Variant::row({1LL})});

  auto step =
      PlanBuilder(context).fixedPointState("t", anchor).project({"n + 1 as n"});

  auto plan = anchor.recursiveCte("t", step).build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::StartsWith("- FixedPoint(name=t):"),
          testing::StartsWith("  - Values:"),
          testing::StartsWith("  - Project:"),
          testing::HasSubstr(":= plus("),
          testing::StartsWith("    - RecursiveReference: name=t"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, fixedPointReplace) {
  auto rowType = ROW("n", BIGINT());
  auto context = DuckSql::context();

  auto anchor = PlanBuilder(context).values(
      rowType, std::vector<Variant>{Variant::row({1LL})});
  auto step =
      PlanBuilder(context).fixedPointState("t", anchor).project({"n + 1 as n"});
  auto convergence = PlanBuilder(context)
                         .fixedPointState("t", anchor)
                         .aggregate({}, {"max(n) as m"})
                         .project({"m >= 10 as done"});

  auto plan = anchor
                  .iterateUntil(
                      "t",
                      step,
                      convergence,
                      /*maxIterations=*/100,
                      /*failAtBound=*/false,
                      /*keyColumns=*/{"n"})
                  .build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::StartsWith(
              "- FixedPoint(name=t, REPLACE, maxIterations=100, failAtBound=false, keyColumns=[n]):"),
          testing::StartsWith("  - Values:"),
          testing::StartsWith("  - Project:"),
          testing::HasSubstr(":= plus("),
          testing::StartsWith("    - RecursiveReference: name=t"),
          testing::StartsWith("  - Project:"),
          testing::HasSubstr("done := gte(m, 10)"),
          testing::StartsWith("    - Aggregate()"),
          testing::HasSubstr("m := max("),
          testing::StartsWith("      - RecursiveReference: name=t"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, graphMatch) {
  auto graph = GraphBuilder(context_, "g")
                   .vertex("A", {"c"})
                   .backedBy("test", {"a"})
                   .edge("B", {})
                   .backedBy(
                       "u",
                       PlanBuilder(context_).tableScan("test"),
                       {"b"},
                       {"test", {"a"}},
                       {"test", {"a"}},
                       {})
                   .build();
  auto plan = PlanBuilder(context_)
                  .startGraphMatch(graph)
                  .path("p", GraphPathSelector::anyShortest())
                  .vertex("x", "A", "x.c = 'Y'")
                  .rightEdge("e", "B")
                  .repeats(1, 3)
                  .vertex("y", "A")
                  .filter("x.c <> y.c")
                  .project({"path_length(p) AS hops"})
                  .endGraphMatch()
                  .planNode();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::StartsWith("- GraphMatch(graph=g): -> ROW<hops:BIGINT>"),
          testing::Eq(
              "    p = ANY_SHORTEST (x IS A WHERE eq(DEREFERENCE(x, c), Y)) "
              "-[e IS B]->{1,3} (y IS A)"),
          testing::Eq("    WHERE neq(DEREFERENCE(x, c), DEREFERENCE(y, c))"),
          testing::Eq("    hops := path_length(p)"),
          testing::Eq("")));
}

TEST_F(PlanPrinterTest, fixedPointSelfJoin) {
  // A step body that joins the recursive relation against itself, producing
  // two distinct RecursiveReferenceNodes in the same step:
  //   WITH RECURSIVE r(n) AS (
  //     SELECT 1
  //     UNION ALL
  //     SELECT r1.n FROM r r1 JOIN r r2 ON r1.n = r2.n
  //   )
  auto rowType = ROW("n", BIGINT());
  auto context = DuckSql::context();

  auto anchor = PlanBuilder(context).values(
      rowType, std::vector<Variant>{Variant::row({1LL})});

  auto right = PlanBuilder(context, /*allowAmbiguousOutputNames=*/true)
                   .fixedPointState("r", anchor)
                   .as("r2");
  auto step = PlanBuilder(context, /*allowAmbiguousOutputNames=*/true)
                  .fixedPointState("r", anchor)
                  .as("r1")
                  .innerJoin(right, "r1.n = r2.n")
                  .project({"r1.n as n"});

  auto plan = anchor.recursiveCte("r", step).build();

  EXPECT_THAT(
      toLines(plan),
      testing::ElementsAre(
          testing::StartsWith("- FixedPoint(name=r):"),
          testing::StartsWith("  - Values:"),
          testing::StartsWith("  - Project:"),
          testing::HasSubstr(":= "),
          testing::StartsWith("    - Join INNER:"),
          testing::StartsWith("      - RecursiveReference: name=r"),
          testing::StartsWith("      - RecursiveReference: name=r"),
          testing::Eq("")));
}

} // namespace
} // namespace facebook::axiom::logical_plan

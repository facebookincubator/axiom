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

#include <folly/Conv.h>
#include <folly/init/Init.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/HiveQueriesTestBase.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/utils/DfFunctions.h"
#include "velox/core/FixedPointPlanNodes.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/type/tests/SubfieldFiltersBuilder.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class PlanTest : public test::HiveQueriesTestBase,
                 public ::testing::WithParamInterface<bool> {
 protected:
  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    createTpchTables(
        {velox::tpch::Table::TBL_NATION,
         velox::tpch::Table::TBL_REGION,
         velox::tpch::Table::TBL_LINEITEM,
         velox::tpch::Table::TBL_PART});
    test::registerDfFunctions(*functionRegistry());
  }

  void SetUp() override {
    useV2_ = GetParam();
    test::HiveQueriesTestBase::SetUp();
  }

  lp::PlanBuilder::Context makeCoercingContext() const {
    auto ctx = makeContext();
    ctx.coercer = &velox::TypeCoercer::defaults();
    return ctx;
  }
};

TEST_P(PlanTest, dedupEmptyArrays) {
  auto logicalPlan =
      lp::PlanBuilder()
          .values(ROW({}), {variant::row({})})
          .map({
              lp::Lit(variant::array({}), ARRAY(ARRAY(REAL()))).as("a"),
              lp::Lit(variant::array({}), ARRAY(MAP(INTEGER(), VARCHAR())))
                  .as("b"),
          })
          .map({
              "typeof(a)",
              "typeof(b)",
          })
          .build();

  auto referencePlan =
      exec::test::PlanBuilder()
          .values({makeRowVector(ROW({}), 1)})
          .project({"'array(array(real))'", "'array(map(integer, varchar))'"})
          .planNode();

  checkSameSingleNode(
      logicalPlan,
      MultiFragmentPlan(
          {{.id = 1, .plan = referencePlan}},
          {},
          MultiFragmentPlan::Options::singleNode()));
}

// Verify that optimizer can handle connectors that do not support filter
// pushdown.
TEST_P(PlanTest, rejectedFilters) {
  const auto mapType = MAP(BIGINT(), DOUBLE());
  testConnector_->addTable(
      "t", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), mapType}));

  auto scan = [&]() {
    lp::PlanBuilder::Context ctx(
        kTestConnectorId,
        kDefaultSchema,
        /*constantEvaluator=*/nullptr,
        test::resolveDfFunction);
    ctx.coercer = &velox::TypeCoercer::defaults();
    ctx.connectorContext = connector::makeTestContext("test");
    return lp::PlanBuilder(ctx).tableScan("t");
  };

  // SELECT a + 2 FROM t WHERE a > 10.
  {
    auto logicalPlan = scan().filter("a > 10").map({"a + 2"});

    auto plan = toSingleNodePlan(logicalPlan.build());

    auto matcher =
        matchScan("t", ROW("a", BIGINT())).filter("a > 10").project().build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // SELECT a + 2 FROM t WHERE b > 10.
  {
    auto logicalPlan = scan().filter("b > 10").map({"a + 2"});

    auto plan = toSingleNodePlan(logicalPlan.build());

    auto matcher = matchScan("t", ROW({"a", "b"}, {BIGINT(), DOUBLE()}))
                       .filter("b > 10.0")
                       .project()
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  optimizerOptions_.pushdownSubfields = true;

  // SELECT * FROM t WHERE c.x > 10.
  {
    auto logicalPlan =
        scan()
            .map(
                {"make_row_from_map(c, array[1,2,3], array['x', 'y', 'z']) as c"})
            .filter("c.x > 10")
            .map({"c.x + 1", "c.y + 2", "c.z + 3"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t", ROW("c", mapType))
                       .filter()
                       .project() // project top-level columns c.x, c.y, c.z
                       .project() // project c.x + 1, c.y + 2, c.z + 3
                       .build();

    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // SELECT 1 FROM t WHERE c.x > 10.
  // -- Filter uses column that's not otherwise used.
  {
    auto logicalPlan =
        scan()
            .map(
                {"make_row_from_map(c, array[1, 2, 3], array['x', 'y', 'z']) as c"})
            .filter("c.x > 10")
            .map({"1"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t", ROW("c", mapType))
                       .filter("c[1] > 10.0")
                       .project({"1"})
                       .build();

    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  // SELECT c.y + 1 FROM t WHERE c.x > 10.
  // -- Filter uses subfield that's not otherwise used.
  {
    auto logicalPlan =
        scan()
            .map(
                {"make_row_from_map(c, array[1, 2, 3], array['x', 'y', 'z']) as c"})
            .filter("c.x > 10")
            .map({"c.y + 1"})
            .build();

    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = matchScan("t", ROW("c", mapType))
                       .filter("c[1] > 10.0")
                       .project() // project top-level column c.y
                       .project() // project c.y + 1
                       .build();

    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

TEST_P(PlanTest, booleanSimplification) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("numbers", ROW({"a", "b", "c"}, BIGINT()));

  struct TestCase {
    std::string expression;
    // Expected filter. std::nullopt means the filter is statically true and is
    // removed; kFalse and kNull mean it admits no rows.
    std::optional<std::string> expectedFilter;
    // Expected projection of the same expression.
    std::string expectedProjection;
  };

  const std::string kFalse{"false"};
  const std::string kNull{"null"};

  // Templated dashboards generate predicates whose branches are selected by
  // comparing literals, leaving branches that reference columns the query
  // never needs.
  std::vector<TestCase> testCases = {
      {"a > 1 and true", "a > 1", "a > 1"},
      {"a > 1 or false", "a > 1", "a > 1"},
      {"a > 1 and false", kFalse, "false"},
      {"a > 1 or true", std::nullopt, "true"},
      {"(a > 1 and true) and (b > 2 and true)",
       "a > 1 and b > 2",
       "a > 1 and b > 2"},
      {"('x' in ('x') and a > 1) or ('y' in ('x') and b > 2)",
       "a > 1",
       "a > 1"},
      // A null argument is not dropped. A filter passes only on TRUE, so it
      // then admits no rows, while a projection keeps the expression.
      {"a > 1 and cast(null as boolean)", kNull, "a > 1 and null"},
  };

  for (const auto& [expr, expectedFilter, expectedProjection] : testCases) {
    {
      SCOPED_TRACE("Filter: " + expr);
      auto logicalPlan = lp::PlanBuilder(makeContext())
                             .tableScan("numbers")
                             .filter(expr)
                             .map({"a + 2"})
                             .build();

      std::shared_ptr<velox::core::PlanMatcher> matcher;
      if (!expectedFilter.has_value()) {
        matcher = matchScan("numbers").project().build();
      } else if (
          expectedFilter.value() == kFalse || expectedFilter.value() == kNull) {
        // A filter that folds to a constant admitting no rows leaves nothing
        // to read, so the scan is replaced with an empty Values.
        matcher = matchValues().build();
      } else {
        matcher = matchScan("numbers")
                      .filter(expectedFilter.value())
                      .project()
                      .build();
      }

      AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
    }

    {
      SCOPED_TRACE("Project: " + expr);
      auto logicalPlan = lp::PlanBuilder(makeContext())
                             .tableScan("numbers")
                             .map({expr})
                             .build();

      auto matcher = matchScan("numbers").project({expectedProjection}).build();
      AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
    }
  }
}

TEST_P(PlanTest, specialFormConstantFold) {
  testConnector_->addTable("numbers", ROW({"a", "b", "c"}, BIGINT()));

  struct TestCase {
    std::string expression;
    std::optional<std::string> expectedExpression;
  };

  const std::string kFalse{"false"};
  const std::string kNull{"null"};

  std::vector<TestCase> filterTestCases = {
      {"1 in (1, 2, 3)", std::nullopt},
      {"if(2 > 1, true, false)", std::nullopt},
      {"true or 2 < 1", std::nullopt},
      {"cast(1 as BOOLEAN)", std::nullopt},
      {"try_cast(1 as BOOLEAN)", std::nullopt},
      {"coalesce(cast(null as boolean), true)", std::nullopt},
      {"case when 2 > 1 then true else false end", std::nullopt},
      {"if(1 > 2, 3 + 4, 4 + 5) > 8", std::nullopt},
      {"1 in (2, 3)", kFalse},
      {"if(2 < 1, true, false)", kFalse},
      {"1 > 2 or false", kFalse},
      {"cast(0 as BOOLEAN)", kFalse},
      {"try_cast(1 as BIGINT) > 4", kFalse},
      {"try(10 / 1) > 4", std::nullopt},
      {"coalesce(cast(null as boolean), false)", kFalse},
      {"case when 1 > 2 then true else false end", kFalse},
      {"try_cast('a' as BIGINT) > 4", kNull},
      {"if(a > b, 1 + 2, c) > b + 3", "if(a > b, 3, c) > b + 3"},
      {"if(a > b, 1 + 2, 3 + 4) > b + 3", "if(a > b, 3, 7) > b + 3"},
  };

  for (const auto& [expr, expected] : filterTestCases) {
    SCOPED_TRACE("Filter: " + expr);
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("numbers")
                           .filter(expr)
                           .map({"a + 2"})
                           .build();

    std::shared_ptr<velox::core::PlanMatcher> matcher;
    if (!expected.has_value()) {
      matcher = matchScan("numbers").project().build();
    } else if (
        useV2_ && (expected.value() == kFalse || expected.value() == kNull)) {
      // A filter that folds to a constant admitting no rows leaves nothing to
      // read, so the scan is replaced with an empty Values.
      matcher = matchValues().build();
    } else {
      matcher = matchScan("numbers").filter(expected.value()).project().build();
    }

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  std::vector<TestCase> projectTestCases = {
      {"if(2 > 1, 1, 0)", "1"},
      {"if(2 < 1, 1, 0)", "0"},
      {"cast(1 as BOOLEAN)", "true"},
      {"cast(0 as BOOLEAN)", "false"},
      {"try_cast(1 as BOOLEAN)", "true"},
      {"coalesce(cast(null as bigint), 42)", "42"},
      {"case when 2 > 1 then 100 else 200 end", "100"},
      {"case when 1 > 2 then 100 else 200 end", "200"},
      {"1 + 2", "3"},
      {"10 - 5", "5"},
      {"3 * 4", "12"},
      {"15 / 3", "5"},
      {"2 + 3 * 4", "14"},
      {"(2 + 3) * 4", "20"},
      {"if(a > b, 1 + 2, c)", "if(a > b, 3, c)"},
      {"if(a > b, 1 + 2, 3 + 4)", "if(a > b, 3, 7)"},
      {"if(true, a, b + 1)", "a"},
      {"if(true, a, 1 / 0)", "a"},
      {"if(false, a + 1, b)", "b"},
      {"if(false, 1 / 0, b)", "b"},
      {"if(cast(null as boolean), a + 1, b)", "b"},
      {"case when a > 0 then 5 + 5 else b + 1 end",
       "case when a > 0 then 10 else b + 1 end"},
      {"case when false then a + 1 when true then b else c + 1 end", "b"},
      {"try(10 / 1)", "10"},
      {"try_cast(1 as BIGINT)", "1"},
      // A same-type cast over a column is dropped, for CAST and TRY_CAST alike.
      {"cast(a as bigint) + 1", "a + 1"},
      {"try_cast(a as bigint) + 1", "a + 1"},
      {"coalesce(1 + 1, a)", "coalesce(2, a)"},
      {"coalesce(cast(null as bigint), 5 * 2)", "10"},
  };

  for (const auto& [expr, expected] : projectTestCases) {
    SCOPED_TRACE("Expression: " + expr);
    auto logicalPlan = lp::PlanBuilder(makeContext())
                           .tableScan("numbers")
                           .project({expr, "a", "b"})
                           .build();

    ASSERT_TRUE(expected.has_value());
    auto matcher =
        matchScan("numbers").project({expected.value(), "a", "b"}).build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  // A simple CASE keeps only the results its literal subject and WHEN values
  // can select. NULL matches no WHEN value. A WHEN value that is not a literal
  // stays, and a later match becomes the ELSE.
  std::vector<std::pair<std::string, std::string>> simpleCaseTestCases = {
      {"CASE 1 WHEN 1 THEN b ELSE c END", "b"},
      {"CASE 1 WHEN 2 THEN 1 / 0 WHEN 1 THEN b ELSE c END", "b"},
      {"CASE 1 WHEN 2 THEN b ELSE c END", "c"},
      {"CASE 1 WHEN 2 THEN b END", "null"},
      {"CASE CAST(NULL AS BIGINT) WHEN 1 THEN b ELSE c END", "c"},
      {"CASE 1 WHEN CAST(NULL AS BIGINT) THEN b ELSE c END", "c"},
      {
          "CASE 1 WHEN a THEN b WHEN 2 THEN 1 / 0 WHEN 1 THEN c END",
          "\"case\"(1, a, b, c)",
      },
  };

  for (const auto& [expr, expected] : simpleCaseTestCases) {
    SCOPED_TRACE("Expression: " + expr);
    auto logicalPlan = parseSelect(
        fmt::format("SELECT {}, a, b FROM numbers", expr), kTestConnectorId);
    auto matcher = matchScan("numbers").project({expected, "a", "b"}).build();
    AXIOM_ASSERT_PLAN_V2(toSingleNodePlan(logicalPlan), matcher);
  }
}

TEST_P(PlanTest, substituteFilterConstants) {
  testConnector_->addTable(
      "items",
      ROW({"id", "field_name", "version_name", "first_value", "values_arr"},
          {BIGINT(), VARCHAR(), VARCHAR(), VARCHAR(), ARRAY(BIGINT())}));

  const auto logicalPlan = parseSelect(
      "SELECT id, field_name, version_name, "
      "CASE WHEN first_value = '' THEN null "
      "WHEN version_name = 'other' AND cardinality(values_arr) > 1 THEN null "
      "WHEN field_name = 'Brand' THEN null ELSE first_value END AS value "
      "FROM items WHERE field_name = 'Gender' "
      "AND version_name IN ('gender')",
      kTestConnectorId);

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchScan(
          "items",
          ROW({"id", "first_value", "field_name", "version_name"},
              {BIGINT(), VARCHAR(), VARCHAR(), VARCHAR()}))
          .filter("field_name = 'Gender' AND version_name = 'gender'")
          .project({
              "id",
              "'Gender'",
              "'gender'",
              "case when first_value = '' then null else first_value end",
          })
          .build());
}

TEST_P(PlanTest, substitutePushedFilterConstants) {
  testConnector_->addTable(
      "projected_items",
      ROW({"id", "field_name", "values_arr"},
          {BIGINT(), VARCHAR(), ARRAY(BIGINT())}));

  const auto logicalPlan = parseSelect(
      "SELECT value FROM ("
      "SELECT field_name AS name, "
      "CASE WHEN field_name = 'Brand' THEN cardinality(values_arr) "
      "ELSE 0 END AS value FROM projected_items "
      "UNION ALL "
      "SELECT field_name, "
      "CASE WHEN field_name = 'Brand' THEN cardinality(values_arr) "
      "ELSE 0 END FROM projected_items) WHERE name = 'Gender'",
      kTestConnectorId);

  const auto matchLeg = [&]() {
    return matchScan("projected_items", ROW("field_name", VARCHAR()))
        .aliases({"field_name"})
        .filter("field_name = 'Gender'")
        .projectNone();
  };

  AXIOM_ASSERT_PLAN_V2(
      toSingleNodePlan(logicalPlan),
      matchLeg().localPartition(matchLeg()).project({"0 as value"}).build());
}

// Verifies that func(..., null, ...) is folded to null for
// default-null-behavior functions and is not folded for
// non-default-null-behavior functions.
TEST_P(PlanTest, nullPropagation) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  struct TestCase {
    std::string expression;
    std::string expectedExpression;
  };

  std::vector<TestCase> testCases = {
      // All-constant: folds via constant evaluation.
      {"element_at(map(array[1], array[10]), null)", "null"},
      // Default-null-behavior function with a null arg and a column arg.
      {"a + null", "null"},
      // Null propagation applies to the top-level function even when a child
      // has non-default null behavior.
      {"coalesce(a, b) + null", "null"},
      // Non-default-null-behavior function: null is NOT propagated.
      {"if(a > 0, b, null)", "if(a > 0, b, null)"},
  };

  for (const auto& [expr, expected] : testCases) {
    SCOPED_TRACE(expr);
    auto plan = toSingleNodePlan(parseSelect(
        fmt::format("SELECT {}, a, b FROM t", expr), kTestConnectorId));
    AXIOM_ASSERT_PLAN(
        plan, matchScan("t").project({expected, "a", "b"}).build());
  }

  // A null argument of coalesce never supplies the result, so it is dropped.
  for (const auto* expr : {"coalesce(a, null)", "coalesce(null, a)"}) {
    SCOPED_TRACE(expr);
    AXIOM_ASSERT_PLAN_V2(
        toSingleNodePlan(parseSelect(
            fmt::format("SELECT {} + b FROM t", expr), kTestConnectorId)),
        matchScan("t").project({"a + b"}).build());
  }
}

TEST_P(PlanTest, inList) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), VARCHAR()}));

  auto scan = [&]() {
    lp::PlanBuilder::Context context(kTestConnectorId, kDefaultSchema);
    context.connectorContext = connector::makeTestContext("test");
    return lp::PlanBuilder(context).tableScan("numbers");
  };

  auto scanMatcher = [&]() { return core::PlanMatcherBuilder().tableScan(); };

  {
    auto logicalPlan = scan().filter("1 in (1, 2, 3)").map({"a + 2"}).build();

    auto matcher = scanMatcher().project().build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
  {
    auto logicalPlan = scan().filter("4 in (1, 2, 3)").map({"a + 2"}).build();

    auto matcher = matchValues().build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }
  {
    auto logicalPlan =
        scan().filter("a in (1, 2, 3) and b > 1.2").map({"a + 2"}).build();

    auto matcher =
        scanMatcher().filter("a in (1, 2, 3) and b > 1.2").project().build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
  {
    auto logicalPlan =
        scan().filter("a in (1, 1, 2, 2, 3)").map({"a + 2"}).build();

    auto matcher = scanMatcher().filter("a in (1, 2, 3)").project().build();

    auto plan = toSingleNodePlan(logicalPlan);
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_P(PlanTest, multipleConnectors) {
  auto extraConnector = std::make_shared<connector::TestConnector>("extra");
  velox::connector::registerConnector(extraConnector);
  connector::ConnectorMetadataRegistry::global().insert(
      "extra", extraConnector->metadata());
  SCOPE_EXIT {
    connector::ConnectorMetadataRegistry::global().erase("extra");
    velox::connector::unregisterConnector("extra");
  };

  testConnector_->addTable("table1", ROW({"a"}, {BIGINT()}));
  extraConnector->addTable("table2", ROW({"b"}, {BIGINT()}));

  auto context = makeContext();
  auto logicalPlan =
      lp::PlanBuilder(context)
          .tableScan("table1")
          .innerJoin(
              lp::PlanBuilder(context).tableScan(
                  "extra", kDefaultSchema, std::string("table2")),
              "a = b")
          .build();
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("table1")
                     .hashJoin(matchScan("table2"))
                     .projectIf(useV2_, {"a", "a"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(PlanTest, filterToJoinEdge) {
  auto nationType = ROW({"n_regionkey"}, BIGINT());
  auto regionType = ROW({"r_regionkey"}, BIGINT());

  auto context = makeContext(exec::test::kHiveConnectorId);
  auto logicalPlan = lp::PlanBuilder(context)
                         .from({"nation", "region"})
                         .map({"n_regionkey", "r_regionkey"})
                         .filter("n_regionkey + 1 = r_regionkey + 1")
                         .build();

  {
    auto plan = toSingleNodePlan(logicalPlan);
    auto matcher = matchHiveScan("nation")
                       .project()
                       .hashJoin(matchHiveScan("region").project())
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  runner::test::DistributedPlanBuilder reference(
      MultiFragmentPlan::Options::singleNode(),
      std::make_shared<core::PlanNodeIdGenerator>());
  hiveScan(reference, "nation", nationType)
      .nestedLoopJoin(
          hiveScan(reference.leaf(), "region", regionType).planNode(),
          {"n_regionkey", "r_regionkey"},
          core::JoinType::kInner)
      .filter("n_regionkey + 1 = r_regionkey + 1");
  const auto referencePlan = reference.build();

  checkSame(logicalPlan, *referencePlan);

  // Add non-deterministic always-true filters to both branches of the join and
  // after the join.
  logicalPlan =
      lp::PlanBuilder(context)
          .tableScan("nation", nationType->names())
          .filter("rand() < 2.0")
          .crossJoin(
              lp::PlanBuilder(context)
                  .tableScan("region", regionType->names())
                  .filter("rand() < 3.0"))
          .filter(
              "n_regionkey + 1 = r_regionkey + 1 and "
              "rand() < cast(n_regionkey + r_regionkey as double) + 4.0")
          .build();

  {
    auto plan = toSingleNodePlan(logicalPlan);
    auto matcher =
        matchHiveScan("nation", {})
            .aliases({"n_regionkey"})
            .project({"n_regionkey + 1 as nk", "n_regionkey"})
            .hashJoinInner(
                matchHiveScan("region", {})
                    .aliases({"r_regionkey"})
                    .project({"r_regionkey + 1 as rk", "r_regionkey"}),
                {.keys = {{"nk = rk"}},
                 .filter =
                     "rand() < cast(n_regionkey + r_regionkey as double) + 4.0",
                 .outputColumnNames = {{"n_regionkey", "r_regionkey"}}})
            .project({"n_regionkey", "r_regionkey"})
            .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  checkSame(logicalPlan, *referencePlan);
}

TEST_P(PlanTest, filterBreakup) {
  const char* filterText =
      "        (\n"
      "                l_partkey = p_partkey\n"
      "                and p_brand = 'Brand#12'\n"
      "                and p_container like 'SM%'\n"
      "                and l_quantity >= 1.0 and l_quantity <= 1.0 + 10.0\n"
      "                and p_size between 1::int and 5::int\n"
      "                and l_shipmode in ('AIR', 'AIR REG')\n"
      "                and l_shipinstruct = 'DELIVER IN PERSON'\n"
      "        )\n"
      "        or\n"
      "        (\n"
      "                p_partkey = l_partkey\n"
      "                and p_brand = 'Brand#23'\n"
      "                and p_container like 'MED%'\n"
      "                and l_quantity >= 10.0 and l_quantity <= 10.0 + 10.0\n"
      "                and p_size between 1::int and 10::int\n"
      "                and l_shipmode in ('AIR', 'AIR REG')\n"
      "                and l_shipinstruct = 'DELIVER IN PERSON'\n"
      "        )\n"
      "        or\n"
      "        (\n"
      "                p_partkey = l_partkey\n"
      "                and p_brand = 'Brand#34'\n"
      "                and p_container like 'LG%'\n"
      "                and l_quantity >= 20.0 and l_quantity <= 20.0 + 10.0\n"
      "                and p_size between 1::int and 15::int\n"
      "                and l_shipmode in ('AIR', 'AIR REG')\n"
      "                and l_shipinstruct = 'DELIVER IN PERSON'\n"
      "        )\n";

  auto context = makeContext(exec::test::kHiveConnectorId);
  auto logicalPlan =
      lp::PlanBuilder(context)
          .from({"lineitem", "part"})
          .filter(filterText)
          .project({"l_extendedprice * (1.0 - l_discount) as part_revenue"})
          .aggregate({}, {"sum(part_revenue)"})
          .build();

  {
    // Expect the per table filters to be extracted from the OR.
    auto lineitemFilters =
        common::test::SubfieldFiltersBuilder()
            .add("l_shipinstruct", common::Filter::equal("DELIVER IN PERSON"))
            .add(
                "l_shipmode",
                common::Filter::in(std::vector<std::string>{"AIR", "AIR REG"}))
            .add("l_quantity", common::Filter::betweenDouble(1.0, 30.0))
            .build();

    auto plan = toSingleNodePlan(logicalPlan);
    auto matcher =
        matchHiveScan("lineitem", std::move(lineitemFilters))
            .hashJoin(matchHiveScan(
                "part",
                common::test::SubfieldFiltersBuilder()
                    .add(
                        "p_brand",
                        common::Filter::in({
                            "Brand#12",
                            "Brand#23",
                            "Brand#34",
                        }))
                    .add("p_size", common::Filter::between(1, 15))
                    .build(),
                "\"and\"("
                "\"or\"(\"or\"(\"and\"((p_brand = 'Brand#12' AND p_container LIKE 'SM%'), p_size between 1 and 5), "
                "           \"and\"((p_brand = 'Brand#23' AND p_container LIKE 'MED%'), p_size between 1 and 10)), "
                "      \"and\"((p_brand = 'Brand#34' AND p_container LIKE 'LG%'), p_size between 1 and 15)), "
                "\"or\"(\"or\"(p_container LIKE 'SM%', p_container LIKE 'MED%'), p_container LIKE 'LG%'))"))
            .project()
            .singleAggregation()
            .build();

    AXIOM_ASSERT_PLAN_V2(plan, matcher);
  }

  runner::test::DistributedPlanBuilder reference(
      MultiFragmentPlan::Options::singleNode(),
      std::make_shared<core::PlanNodeIdGenerator>(),
      pool_.get());
  hiveScan(reference, "lineitem", getSchema("lineitem"))
      .hashJoin(
          {"l_partkey"},
          {"p_partkey"},
          hiveScan(reference.leaf(), "part", getSchema("part")).planNode(),
          filterText,
          {"l_extendedprice", "l_discount"})
      .project({"l_extendedprice * (1.0 - l_discount) as part_revenue"})
      .singleAggregation({}, {"sum(part_revenue)"});

  checkSame(logicalPlan, *reference.build());
}

TEST_P(PlanTest, values) {
  auto nationType =
      ROW({"n_nationkey", "n_regionkey", "n_name", "n_comment"},
          {BIGINT(), BIGINT(), VARCHAR(), VARCHAR()});

  const std::vector<std::string>& names = nationType->names();

  auto rowVector = makeRowVector(
      names,
      {
          makeFlatVector<int64_t>({10, 20, 30}),
          makeFlatVector<int64_t>({1, 2, 3}),
          makeFlatVector<StringView>({"nation1", "nation2", "nation3"}),
          makeFlatVector<StringView>({"comment1", "comment2", "comment3"}),
      });

  {
    auto context = makeContext();
    auto makeLogicalPlan = [&](const std::string& filter) {
      return lp::PlanBuilder(context)
          .values({rowVector})
          .filter(filter)
          .project({"n_nationkey", "n_regionkey"});
    };

    auto logicalPlanExcept =
        lp::PlanBuilder(context)
            .setOperation(
                lp::SetOperation::kExcept,
                {
                    makeLogicalPlan("n_nationkey < 21"),
                    makeLogicalPlan("n_nationkey > 16"),
                    makeLogicalPlan("n_nationkey <= 5"),
                })
            .project({"n_nationkey", "n_regionkey + 1 as rk"})
            .filter("rk in (1, 2, 4, 5)")
            .build();

    auto referencePlanExcept =
        exec::test::PlanBuilder(pool_.get())
            .values({rowVector})
            .filter("n_nationkey > 5 and n_nationkey <= 16")
            .project({"n_nationkey", "n_regionkey + 1 as rk"})
            .filter("rk in (1, 2, 4, 5)")
            .planNode();

    checkSame(
        logicalPlanExcept,
        MultiFragmentPlan(
            {{.id = 1, .plan = referencePlanExcept}},
            {},
            MultiFragmentPlan::Options::singleNode()));
  }

  // In this test, we verify that the optimizer can handle
  // combinations of logical plans with different leaf types (table scan vs
  // values) and that it can generate the correct physical plan for each
  // combination.
  // We check following cases:
  // 1. t1 join t2
  // 2. t1 join (t2 join t3)
  // 3. t1 join (t2 join (t3 join t4))
  // t* can be either table scan or values.
  // We don't check produced plan, only that it results in the same rows as
  // correct exection plan.
  {
    auto ctx = makeContext(exec::test::kHiveConnectorId);
    auto makeLogicalPlan = [&](uint8_t leafType,
                               const std::string& filter,
                               std::string_view alias) {
      auto plan = lp::PlanBuilder(ctx);
      if (leafType == 0) {
        plan.tableScan("nation", names);
      } else {
        plan.values({rowVector});
      }
      return plan.filter(filter).project({
          fmt::format("n_nationkey AS {}1", alias),
          fmt::format("n_regionkey AS {}2", alias),
          fmt::format("n_comment AS {}3", alias),
      });
    };

    // Adds the leaf, filter and projection of one join side to 'plan'.
    auto addPhysicalPlan =
        [&](auto&& plan,
            int leafType,
            const std::string& filter,
            std::string_view alias) -> exec::test::PlanBuilder& {
      if (leafType == 0) {
        hiveScan(plan, "nation", nationType);
      } else {
        plan.values({rowVector});
      }
      return plan.filter(filter).project({
          fmt::format("n_nationkey AS {}1", alias),
          fmt::format("n_regionkey AS {}2", alias),
          fmt::format("n_comment AS {}3", alias),
      });
    };

    auto numJoins = 1;
    auto numCombinations = 1 << (numJoins + 1);
    for (int32_t i = 0; i < numCombinations; ++i) {
      const int leafType1 = bits::isBitSet(&i, 0);
      const int leafType2 = bits::isBitSet(&i, 1);

      SCOPED_TRACE(fmt::format("Join: {} x {}", leafType1, leafType2));

      auto logicalPlan =
          makeLogicalPlan(leafType1, "n_regionkey < 3", "x")
              .innerJoin(
                  makeLogicalPlan(leafType2, "n_regionkey > 1", "y"), "x2 = y2")
              .project({"x1", "x2", "y3"})
              .build();

      runner::test::DistributedPlanBuilder reference(
          MultiFragmentPlan::Options::singleNode(),
          std::make_shared<core::PlanNodeIdGenerator>(),
          pool_.get());
      addPhysicalPlan(reference, leafType1, "n_regionkey < 3", "x")
          .hashJoin(
              "x2 = y2",
              addPhysicalPlan(
                  reference.leaf(), leafType2, "n_regionkey > 1", "y")
                  .planNode(),
              {"x1", "x2", "y3"});

      checkSame(logicalPlan, *reference.build());
    }

    numJoins = 2;
    numCombinations = 1 << (numJoins + 1);
    for (int32_t i = 0; i < numCombinations; ++i) {
      const int leafType1 = bits::isBitSet(&i, 0);
      const int leafType2 = bits::isBitSet(&i, 1);
      const int leafType3 = bits::isBitSet(&i, 2);

      SCOPED_TRACE(
          fmt::format("Join: {} x {} x {}", leafType1, leafType2, leafType3));

      auto logicalPlan =
          makeLogicalPlan(leafType1, "n_regionkey < 3", "x")
              .innerJoin(
                  makeLogicalPlan(leafType2, "n_regionkey < 3", "y")
                      .join(
                          makeLogicalPlan(leafType3, "n_regionkey > 1", "z"),
                          "y2 = z2",
                          lp::JoinType::kInner),
                  "x2 = y2")
              .project({"x1", "x2", "y1", "z3"})
              .build();

      runner::test::DistributedPlanBuilder reference(
          MultiFragmentPlan::Options::singleNode(),
          std::make_shared<core::PlanNodeIdGenerator>(),
          pool_.get());
      addPhysicalPlan(reference, leafType1, "n_regionkey < 3", "x")
          .hashJoin(
              "x2 = y2",
              addPhysicalPlan(
                  reference.leaf(), leafType2, "n_regionkey < 3", "y")
                  .hashJoin(
                      "y2 = z2",
                      addPhysicalPlan(
                          reference.leaf(), leafType3, "n_regionkey > 1", "z")
                          .planNode(),
                      {"y1", "y2", "z3"})
                  .planNode(),
              {"x1", "x2", "y1", "z3"});

      checkSame(logicalPlan, *reference.build());
    }

    numJoins = 3;
    numCombinations = 1 << (numJoins + 1);
    for (int32_t i = 0; i < numCombinations; ++i) {
      const int leafType1 = bits::isBitSet(&i, 0);
      const int leafType2 = bits::isBitSet(&i, 1);
      const int leafType3 = bits::isBitSet(&i, 2);
      const int leafType4 = bits::isBitSet(&i, 3);

      SCOPED_TRACE(
          fmt::format(
              "Join: {} x {} x {} x {}",
              leafType1,
              leafType2,
              leafType3,
              leafType4));

      auto logicalPlan =
          makeLogicalPlan(leafType1, "n_regionkey < 3", "x")
              .innerJoin(
                  makeLogicalPlan(leafType2, "n_regionkey < 3", "y")
                      .join(
                          makeLogicalPlan(leafType3, "n_regionkey < 3", "z")
                              .join(
                                  makeLogicalPlan(
                                      leafType4, "n_regionkey > 1", "w"),
                                  "z2 == w2",
                                  lp::JoinType::kInner)
                              .project({"z1", "z2", "w3"}),
                          "y2 == z2",
                          lp::JoinType::kInner)
                      .project({"y1", "y2", "z1", "w3"}),
                  "x2 = y2")
              .project({"x1", "x2", "y1", "z1", "w3"})
              .build();

      runner::test::DistributedPlanBuilder reference(
          MultiFragmentPlan::Options::singleNode(),
          std::make_shared<core::PlanNodeIdGenerator>(),
          pool_.get());
      addPhysicalPlan(reference, leafType1, "n_regionkey < 3", "x")
          .hashJoin(
              "x2 = y2",
              addPhysicalPlan(
                  reference.leaf(), leafType2, "n_regionkey < 3", "y")
                  .hashJoin(
                      "y2 = z2",
                      addPhysicalPlan(
                          reference.leaf(), leafType3, "n_regionkey < 3", "z")
                          .hashJoin(
                              "z2 = w2",
                              addPhysicalPlan(
                                  reference.leaf(),
                                  leafType4,
                                  "n_regionkey > 1",
                                  "w")
                                  .planNode(),
                              {"z1", "z2", "w3"})
                          .planNode(),
                      {"y1", "y2", "z1", "w3"})
                  .planNode(),
              {"x1", "x2", "y1", "z1", "w3"});

      checkSame(logicalPlan, *reference.build());
    }
  }
}

TEST_P(PlanTest, parallelCse) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, INTEGER()));

  {
    auto logicalPlan =
        lp::PlanBuilder(makeCoercingContext())
            .tableScan("t", {"a", "b", "c"})
            .map({"a + b + c as x"})
            .map({
                "contains(array[1], cast(if(cast(x as real) < 0, ceil(cast(x as real)), floor(cast(x as real))) as int)) as a",
            })
            .build();

    optimizerOptions_.parallelProjectWidth = 2;
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = core::PlanMatcherBuilder()
                       .tableScan()
                       .parallelProject()
                       .project()
                       .build();

    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }

  {
    auto logicalPlan =
        lp::PlanBuilder(makeCoercingContext())
            .tableScan("t", {"a", "b", "c"})
            .with({"a + b as ab"})
            .with({"ab + c as x"})
            .map(
                {"contains(array[1], cast(if(cast(x as real) < 0, ceil(cast(x as real)), floor(cast(x as real))) as int)) as a",
                 "ab"})
            .build();
    auto plan = toSingleNodePlan(logicalPlan);

    auto matcher = core::PlanMatcherBuilder()
                       .tableScan()
                       .parallelProject({"a + b", "c"})
                       .parallelProject()
                       .project()
                       .build();

    AXIOM_ASSERT_PLAN_V1(plan, matcher);
  }
}

TEST_P(PlanTest, lastProjection) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), VARCHAR()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("numbers", {"a", "b"})
                         .aggregate({"a", "b"}, {"count(1)"})
                         .project({"a"})
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = core::PlanMatcherBuilder()
                     .tableScan()
                     .singleAggregation()
                     .project({"a"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(PlanTest, orderByDuplicateKeys) {
  testConnector_->addTable("t", ROW({"a"}, {BIGINT()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .project({"2 * a AS x", "a * 2 AS y"})
                         .orderBy({"x DESC", "y ASC"})
                         .build();
  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t")
                     .project({"multiply(a, 2) as x"})
                     .orderBy({"x DESC"})
                     .project({"x", "x"})
                     .build();

  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(PlanTest, lambdaArgs) {
  testConnector_->addTable(
      "t", ROW({"a", "b"}, {ARRAY(ARRAY(REAL())), BIGINT()}));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .with({"b * 2 as x"})
                         .with({
                             "transform(a, x -> cardinality(x) + b)[1] as y",
                             "transform(a, xx -> cardinality(xx) + b)[1] as z",
                         })
                         .build();

  auto plan = toSingleNodePlan(logicalPlan);

  auto matcher = matchScan("t").project().build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_P(PlanTest, outputNames) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));

  auto test = [&](std::string_view sql,
                  const std::vector<std::string>& expectedNames) {
    auto logicalPlan = parseSelect(sql, kTestConnectorId);
    auto plan = toSingleNodePlan(logicalPlan);
    EXPECT_THAT(
        plan->outputType()->names(), testing::ElementsAreArray(expectedNames))
        << sql;
  };

  // Duplicate output names.
  test("SELECT a, a FROM t", {"a", "a"});
  test("SELECT a AS x, b AS x FROM t", {"x", "x"});
  test("SELECT *, * FROM t", {"a", "b", "a", "b"});

  // Empty output names.
  test(R"(SELECT a AS "", b FROM t)", {"", "b"});
}

// A plan numbers its nodes, those of nested plans included, from
// firstPlanNodeId, and maxPlanNodeId() is the largest of them.
TEST_P(PlanTest, firstPlanNodeId) {
  if (!useV2_) {
    return;
  }

  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  const auto planNodeIds = [](const MultiFragmentPlan& plan) {
    std::vector<int32_t> ids;
    std::function<void(const core::PlanNode&)> collect =
        [&](const core::PlanNode& node) {
          ids.push_back(folly::to<int32_t>(node.id()));
          for (const auto& source : node.sources()) {
            collect(*source);
          }
          if (const auto* fixedPoint = node.as<core::FixedPointNode>()) {
            for (const auto& nested : fixedPoint->nestedPlans()) {
              collect(*nested);
            }
          }
        };
    for (const auto& stage : plan.stages()) {
      collect(*stage.plan);
    }
    return ids;
  };

  constexpr int32_t kOffset{100};
  for (const auto* sql :
       {"SELECT a, sum(b) FROM t GROUP BY a",
        "WITH RECURSIVE counter(n) AS ("
        "VALUES 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 10) "
        "SELECT * FROM counter"}) {
    SCOPED_TRACE(sql);
    const auto logicalPlan = parseSelect(sql, kTestConnectorId);
    MultiFragmentPlan::Options options{
        .maxRemotePartitions = 4, .maxLocalPartitions = 4};
    const auto plan = planVelox(logicalPlan, options).plan;
    options.firstPlanNodeId = kOffset;
    const auto shiftedPlan = planVelox(logicalPlan, options).plan;

    auto expectedIds = planNodeIds(*plan);
    EXPECT_EQ(
        plan->maxPlanNodeId(),
        *std::max_element(expectedIds.begin(), expectedIds.end()));
    for (auto& id : expectedIds) {
      id += kOffset;
    }
    EXPECT_THAT(
        planNodeIds(*shiftedPlan), testing::ElementsAreArray(expectedIds));
    EXPECT_EQ(plan->maxPlanNodeId() + kOffset, shiftedPlan->maxPlanNodeId());
  }
}

AXIOM_INSTANTIATE_V1_V2(PlanTest);

} // namespace
} // namespace facebook::axiom::optimizer

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}

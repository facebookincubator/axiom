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
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/core/FixedPointPlanNodes.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;

class PlanTest : public test::QueryTestBase {};

// Verify that optimizer can handle connectors that do not support filter
// pushdown.
TEST_F(PlanTest, rejectedFilters) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), DOUBLE()}));

  {
    const std::string query = "SELECT a + 2 FROM t WHERE a > 10";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("t", ROW("a", BIGINT())).filter("a > 10").project().build());
  }

  {
    const std::string query = "SELECT a + 2 FROM t WHERE b > 10";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("t", ROW({"a", "b"}, {BIGINT(), DOUBLE()}))
            .filter("b > 10.0")
            .project()
            .build());
  }
}

TEST_F(PlanTest, booleanSimplification) {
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
      const auto query =
          fmt::format("SELECT a + 2 FROM numbers WHERE {}", expr);
      SCOPED_TRACE(query);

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

      AXIOM_ASSERT_PLAN(toSingleNodePlan(parseSelect(query)), matcher);
    }

    {
      const auto query = fmt::format("SELECT {} FROM numbers", expr);
      SCOPED_TRACE(query);
      AXIOM_ASSERT_PLAN(
          toSingleNodePlan(parseSelect(query)),
          matchScan("numbers").project({expectedProjection}).build());
    }
  }
}

TEST_F(PlanTest, specialFormConstantFold) {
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
      {"if(a > b, 1 + 2, 3 + 4) > b + 3",
       "cast(if(a > b, 3, 7) as bigint) > b + 3"},
  };

  for (const auto& [expr, expected] : filterTestCases) {
    const auto query = fmt::format("SELECT a + 2 FROM numbers WHERE {}", expr);
    SCOPED_TRACE(query);

    std::shared_ptr<velox::core::PlanMatcher> matcher;
    if (!expected.has_value()) {
      matcher = matchScan("numbers").project().build();
    } else if (expected.value() == kFalse || expected.value() == kNull) {
      // A filter that folds to a constant admitting no rows leaves nothing to
      // read, so the scan is replaced with an empty Values.
      matcher = matchValues().build();
    } else {
      matcher = matchScan("numbers").filter(expected.value()).project().build();
    }

    AXIOM_ASSERT_PLAN(toSingleNodePlan(parseSelect(query)), matcher);
  }

  std::vector<std::pair<std::string, std::string>> projectTestCases = {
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
    const auto query = fmt::format("SELECT {}, a, b FROM numbers", expr);
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("numbers").project({expected, "a", "b"}).build());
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
    const auto query = fmt::format("SELECT {}, a, b FROM numbers", expr);
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("numbers").project({expected, "a", "b"}).build());
  }
}

TEST_F(PlanTest, substituteFilterConstants) {
  testConnector_->addTable(
      "items",
      ROW({"id", "field_name", "version_name", "first_value", "values_arr"},
          {BIGINT(), VARCHAR(), VARCHAR(), VARCHAR(), ARRAY(BIGINT())}));

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT id, field_name, version_name, "
          "CASE WHEN first_value = '' THEN null "
          "WHEN version_name = 'other' AND cardinality(values_arr) > 1 THEN null "
          "WHEN field_name = 'Brand' THEN null ELSE first_value END AS value "
          "FROM items WHERE field_name = 'Gender' "
          "AND version_name IN ('gender')")),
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

TEST_F(PlanTest, substitutePushedFilterConstants) {
  testConnector_->addTable(
      "projected_items",
      ROW({"id", "field_name", "values_arr"},
          {BIGINT(), VARCHAR(), ARRAY(BIGINT())}));

  const auto matchLeg = [&]() {
    return matchScan("projected_items", ROW("field_name", VARCHAR()))
        .aliases({"field_name"})
        .filter("field_name = 'Gender'")
        .projectNone();
  };

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT value FROM ("
          "SELECT field_name AS name, "
          "CASE WHEN field_name = 'Brand' THEN cardinality(values_arr) "
          "ELSE 0 END AS value FROM projected_items "
          "UNION ALL "
          "SELECT field_name, "
          "CASE WHEN field_name = 'Brand' THEN cardinality(values_arr) "
          "ELSE 0 END FROM projected_items) WHERE name = 'Gender'")),
      matchLeg().localPartition(matchLeg()).project({"0 as value"}).build());
}

// Verifies that func(..., null, ...) is folded to null for
// default-null-behavior functions and is not folded for
// non-default-null-behavior functions.
TEST_F(PlanTest, nullPropagation) {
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
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(
            parseSelect(fmt::format("SELECT {}, a, b FROM t", expr))),
        matchScan("t").project({expected, "a", "b"}).build());
  }

  // A null argument of coalesce never supplies the result, so it is dropped.
  for (const auto* expr : {"coalesce(a, null)", "coalesce(null, a)"}) {
    SCOPED_TRACE(expr);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(
            parseSelect(fmt::format("SELECT {} + b FROM t", expr))),
        matchScan("t").project({"a + b"}).build());
  }
}

TEST_F(PlanTest, inList) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), VARCHAR()}));

  {
    const std::string query = "SELECT a + 2 FROM numbers WHERE 1 IN (1, 2, 3)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("numbers").project().build());
  }
  {
    const std::string query = "SELECT a + 2 FROM numbers WHERE 4 IN (1, 2, 3)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)), matchValues().build());
  }
  {
    const std::string query =
        "SELECT a + 2 FROM numbers WHERE a IN (1, 2, 3) AND b > 1.2";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("numbers")
            .filter("a in (1, 2, 3) and b > 1.2")
            .project()
            .build());
  }
  {
    const std::string query =
        "SELECT a + 2 FROM numbers WHERE a IN (1, 1, 2, 2, 3)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("numbers").filter("a in (1, 2, 3)").project().build());
  }
}

TEST_F(PlanTest, multipleConnectors) {
  auto extraConnector = std::make_shared<connector::TestConnector>("extra");
  velox::connector::registerConnector(extraConnector);
  connector::ConnectorMetadataRegistry::global().insert(
      "extra", extraConnector->metadata());
  SCOPE_EXIT {
    connector::ConnectorMetadataRegistry::global().erase("extra");
    velox::connector::unregisterConnector("extra");
  };

  testConnector_->addTable("table1", ROW("a", BIGINT()));
  extraConnector->addTable("table2", ROW("b", BIGINT()));

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT * FROM table1 JOIN extra.\"default\".table2 ON a = b")),
      matchScan("table1")
          .hashJoin(matchScan("table2"))
          .project({"a", "a"})
          .build());
}

TEST_F(PlanTest, filterToJoinEdge) {
  testConnector_->addTable("t", ROW("a", BIGINT()));
  testConnector_->addTable("u", ROW("x", BIGINT()));

  {
    const std::string query = "SELECT a, x FROM t, u WHERE a + 1 = x + 1";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("t").project().hashJoin(matchScan("u").project()).build());
  }

  // Non-deterministic always-true filters on both inputs and above the join.
  {
    const std::string query =
        "SELECT a, x "
        "FROM (SELECT a FROM t WHERE rand() < 2.0), "
        "  (SELECT x FROM u WHERE rand() < 3.0) "
        "WHERE a + 1 = x + 1 AND rand() < CAST(a + x AS DOUBLE) + 4.0";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(parseSelect(query)),
        matchScan("t")
            .project({"a + 1 as ta", "a"})
            .hashJoinInner(
                matchScan("u").project({"x + 1 as ux", "x"}),
                {.keys = {{"ta = ux"}},
                 .filter = "rand() < cast(a + x as double) + 4.0",
                 .outputColumnNames = {{"a", "x"}}})
            .build());
  }
}

TEST_F(PlanTest, lastProjection) {
  testConnector_->addTable(
      "numbers", ROW({"a", "b", "c"}, {BIGINT(), DOUBLE(), VARCHAR()}));

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT a FROM (SELECT a, b, count(1) FROM numbers GROUP BY a, b)")),
      matchScan("numbers").singleAggregation().project({"a"}).build());
}

TEST_F(PlanTest, orderByDuplicateKeys) {
  testConnector_->addTable("t", ROW("a", BIGINT()));

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT 2 * a AS x, a * 2 AS y FROM t ORDER BY x DESC, y ASC")),
      matchScan("t")
          .project({"multiply(a, 2) as x"})
          .orderBy({"x DESC"})
          .project({"x", "x"})
          .build());
}

TEST_F(PlanTest, lambdaArgs) {
  testConnector_->addTable(
      "t", ROW({"a", "b"}, {ARRAY(ARRAY(REAL())), BIGINT()}));

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(parseSelect(
          "SELECT *, "
          "  transform(a, x -> cardinality(x) + b)[1] AS y, "
          "  transform(a, xx -> cardinality(xx) + b)[1] AS z "
          "FROM (SELECT *, b * 2 AS x FROM t)")),
      matchScan("t").project().build());
}

TEST_F(PlanTest, outputNames) {
  testConnector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));

  auto test = [&](std::string_view sql,
                  const std::vector<std::string>& expectedNames) {
    EXPECT_THAT(
        toSingleNodePlan(parseSelect(sql))->outputType()->names(),
        testing::ElementsAreArray(expectedNames))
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
TEST_F(PlanTest, firstPlanNodeId) {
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
    const auto logicalPlan = parseSelect(sql);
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

} // namespace
} // namespace facebook::axiom::optimizer

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}

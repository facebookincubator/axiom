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

#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/LogicalPlanNode.h"

#include <gtest/gtest.h>
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/GraphBuilder.h"
#include "axiom/logical_plan/GraphMatchBuilder.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "velox/type/Type.h"
#include "velox/vector/tests/utils/VectorMaker.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

class LogicalPlanNodeEqualityTest : public testing::Test {
 protected:
  static PlanBuilder makePlanBuilder() {
    return PlanBuilder(DuckSql::context());
  }

  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();
  }

  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
  test::VectorMaker maker_{pool_.get()};
};

TEST_F(LogicalPlanNodeEqualityTest, values) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder().values({"x", "y"}, rows).planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different id — still equal because id_ is not compared.
  auto ctx = DuckSql::context();
  ctx.planNodeIdGenerator->next();
  auto differentId = PlanBuilder(ctx).values({"x", "y"}, rows).planNode();
  EXPECT_EQ(*makeNode(), *differentId);

  // Different data.
  std::vector<std::vector<std::string>> differentRows = {
      {"99", "10"}, {"2", "20"}};
  auto differentData =
      makePlanBuilder().values({"x", "y"}, differentRows).planNode();
  EXPECT_NE(*makeNode(), *differentData);

  // Different cardinality.
  std::vector<std::vector<std::string>> moreRowsData = {
      {"1", "10"}, {"2", "20"}, {"3", "30"}};
  auto moreRows = makePlanBuilder().values({"x", "y"}, moreRowsData).planNode();
  EXPECT_NE(*makeNode(), *moreRows);

  // Variant-based ValuesNode equality.
  auto makeVariantValues = [] {
    return makePlanBuilder()
        .values(ROW("a", BIGINT()), {Variant::row({Variant(int64_t{1})})})
        .planNode();
  };
  EXPECT_EQ(*makeVariantValues(), *makeVariantValues());

  auto variantValuesDifferent =
      makePlanBuilder()
          .values(ROW("a", BIGINT()), {Variant::row({Variant(int64_t{99})})})
          .planNode();
  EXPECT_NE(*makeVariantValues(), *variantValuesDifferent);

  // Vector-based ValuesNode equality.
  auto makeVectorValues = [this] {
    auto vec = maker_.rowVector(
        {"a"}, {maker_.flatVectorNullable<int64_t>({1, std::nullopt, 3})});
    return makePlanBuilder().values({vec}).planNode();
  };
  EXPECT_EQ(*makeVectorValues(), *makeVectorValues());

  auto vectorDifferent =
      maker_.rowVector({"a"}, {maker_.flatVector<int64_t>({99})});
  auto valuesNodeDifferent =
      makePlanBuilder().values({vectorDifferent}).planNode();
  EXPECT_NE(*makeVectorValues(), *valuesNodeDifferent);
}

TEST_F(LogicalPlanNodeEqualityTest, tableScan) {
  auto type = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  auto makeScan = [&](std::string connectorId = "hive",
                      std::string tableName = "t",
                      std::vector<std::string> columns = {"col_a", "col_b"}) {
    return std::make_shared<TableScanNode>(
        "1",
        type,
        std::move(connectorId),
        SchemaTableName{"default", std::move(tableName)},
        std::move(columns));
  };

  EXPECT_EQ(*makeScan(), *makeScan());

  // Different connector id.
  EXPECT_NE(*makeScan(), *makeScan("iceberg"));

  // Different table name.
  EXPECT_NE(*makeScan(), *makeScan("hive", "other"));

  // Different column names.
  EXPECT_NE(*makeScan(), *makeScan("hive", "t", {"col_x", "col_y"}));
}

TEST_F(LogicalPlanNodeEqualityTest, filter) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .filter("x > 0")
        .planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different predicate.
  auto filterDifferent =
      makePlanBuilder().values({"x", "y"}, rows).filter("x > 5").planNode();
  EXPECT_NE(*makeNode(), *filterDifferent);

  // Different input.
  std::vector<std::vector<std::string>> differentRows = {
      {"99", "10"}, {"2", "20"}};
  auto filterDifferentInput = makePlanBuilder()
                                  .values({"x", "y"}, differentRows)
                                  .filter("x > 0")
                                  .planNode();
  EXPECT_NE(*makeNode(), *filterDifferentInput);
}

TEST_F(LogicalPlanNodeEqualityTest, project) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .project({"x + y as result"})
        .planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different expression.
  auto projectDifferent = makePlanBuilder()
                              .values({"x", "y"}, rows)
                              .project({"x - y as result"})
                              .planNode();
  EXPECT_NE(*makeNode(), *projectDifferent);

  // Different names.
  auto projectDifferentName = makePlanBuilder()
                                  .values({"x", "y"}, rows)
                                  .project({"x + y as other"})
                                  .planNode();
  EXPECT_NE(*makeNode(), *projectDifferentName);
}

TEST_F(LogicalPlanNodeEqualityTest, aggregate) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .aggregate({"x"}, {"sum(y) as total"})
        .planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different aggregate function.
  auto aggregateDifferent = makePlanBuilder()
                                .values({"x", "y"}, rows)
                                .aggregate({"x"}, {"avg(y) as total"})
                                .planNode();
  EXPECT_NE(*makeNode(), *aggregateDifferent);

  // Different output names.
  auto aggregateDifferentNames = makePlanBuilder()
                                     .values({"x", "y"}, rows)
                                     .aggregate({"x"}, {"sum(y) as value"})
                                     .planNode();
  EXPECT_NE(*makeNode(), *aggregateDifferentNames);
}

TEST_F(LogicalPlanNodeEqualityTest, join) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  std::vector<std::vector<std::string>> rightRows = {{"1", "2"}};

  auto makeJoin = [&rows, &rightRows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .innerJoin(makePlanBuilder().values({"a", "b"}, rightRows), "x = a")
        .planNode();
  };

  EXPECT_EQ(*makeJoin(), *makeJoin());

  // Different join type.
  auto joinLeft =
      makePlanBuilder()
          .values({"x", "y"}, rows)
          .leftJoin(makePlanBuilder().values({"a", "b"}, rightRows), "x = a")
          .planNode();
  EXPECT_NE(*makeJoin(), *joinLeft);

  // No condition (cross join) vs with condition.
  auto makeCrossJoin = [&rows, &rightRows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .crossJoin(makePlanBuilder().values({"a", "b"}, rightRows))
        .planNode();
  };
  EXPECT_NE(*makeJoin(), *makeCrossJoin());

  // Two cross joins are equal.
  EXPECT_EQ(*makeCrossJoin(), *makeCrossJoin());

  // A hint vs none.
  auto hinted = makePlanBuilder()
                    .values({"x", "y"}, rows)
                    .innerJoin(
                        makePlanBuilder().values({"a", "b"}, rightRows),
                        "x = a",
                        {{std::string(JoinNode::kDistribution),
                          std::string(JoinNode::kShipLeftKeys)}})
                    .planNode();
  EXPECT_NE(*makeJoin(), *hinted);
}

TEST_F(LogicalPlanNodeEqualityTest, lateralJoin) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  std::vector<std::vector<std::string>> rightRows = {{"1", "2"}};

  auto makeLateral = [&rows, &rightRows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .lateralJoin(
            makePlanBuilder().values({"a", "b"}, rightRows),
            "x = a",
            JoinType::kInner)
        .planNode();
  };

  EXPECT_EQ(*makeLateral(), *makeLateral());

  // Different join type.
  auto lateralLeft = makePlanBuilder()
                         .values({"x", "y"}, rows)
                         .lateralJoin(
                             makePlanBuilder().values({"a", "b"}, rightRows),
                             "x = a",
                             JoinType::kLeft)
                         .planNode();
  EXPECT_NE(*makeLateral(), *lateralLeft);

  // Different right side.
  auto lateralOtherRight =
      makePlanBuilder()
          .values({"x", "y"}, rows)
          .lateralJoin(
              makePlanBuilder().values({"a", "b"}, rightRows).filter("b > 0"),
              "x = a",
              JoinType::kInner)
          .planNode();
  EXPECT_NE(*makeLateral(), *lateralOtherRight);

  // No condition (cross) vs with condition.
  auto makeCross = [&rows, &rightRows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .lateralJoin(
            makePlanBuilder().values({"a", "b"}, rightRows),
            std::nullopt,
            JoinType::kInner)
        .planNode();
  };
  EXPECT_NE(*makeLateral(), *makeCross());
  EXPECT_EQ(*makeCross(), *makeCross());

  // A lateral join differs from a regular join of the same shape.
  auto regularJoin =
      makePlanBuilder()
          .values({"x", "y"}, rows)
          .innerJoin(makePlanBuilder().values({"a", "b"}, rightRows), "x = a")
          .planNode();
  EXPECT_NE(*makeLateral(), *regularJoin);
}

TEST_F(LogicalPlanNodeEqualityTest, vectorSearch) {
  const PlanBuilder::VectorSearch search{
      .probeEmbedding = "b",
      .buildEmbedding = "e",
      .k = 1,
      .scoreName = "score"};
  auto makeSearch = [](const PlanBuilder::VectorSearch& search,
                       const std::string& condition = "c = d",
                       JoinType joinType = JoinType::kInner) {
    return makePlanBuilder()
        .emptyValues(
            ROW({{"a", BIGINT()}, {"b", ARRAY(REAL())}, {"c", VARCHAR()}}))
        .vectorSearch(
            makePlanBuilder().emptyValues(
                ROW({{"d", VARCHAR()}, {"e", ARRAY(REAL())}})),
            condition,
            joinType,
            search)
        .planNode();
  };

  EXPECT_EQ(*makeSearch(search), *makeSearch(search));
  EXPECT_NE(*makeSearch(search), *makeSearch(search, "c = d", JoinType::kLeft));
  EXPECT_NE(*makeSearch(search), *makeSearch(search, ""));

  auto other = search;
  other.k = 2;
  EXPECT_NE(*makeSearch(search), *makeSearch(other));

  other = search;
  other.hints = {{"ivf.nprobe", "4"}};
  EXPECT_NE(*makeSearch(search), *makeSearch(other));

  other = search;
  other.scoreName = "x";
  EXPECT_NE(*makeSearch(search), *makeSearch(other));

  other = search;
  other.scoreName = std::nullopt;
  EXPECT_NE(*makeSearch(search), *makeSearch(other));
}

TEST_F(LogicalPlanNodeEqualityTest, sort) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder().values({"x", "y"}, rows).sort({"x"}).planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different sort order.
  auto sortDesc =
      makePlanBuilder().values({"x", "y"}, rows).sort({"x DESC"}).planNode();
  EXPECT_NE(*makeNode(), *sortDesc);

  // Different sort key.
  auto sortY =
      makePlanBuilder().values({"x", "y"}, rows).sort({"y"}).planNode();
  EXPECT_NE(*makeNode(), *sortY);
}

TEST_F(LogicalPlanNodeEqualityTest, limit) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder().values({"x", "y"}, rows).limit(0, 10).planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different count.
  auto limitDifferentCount =
      makePlanBuilder().values({"x", "y"}, rows).limit(0, 20).planNode();
  EXPECT_NE(*makeNode(), *limitDifferentCount);

  // Different offset.
  auto limitDifferentOffset =
      makePlanBuilder().values({"x", "y"}, rows).limit(5, 10).planNode();
  EXPECT_NE(*makeNode(), *limitDifferentOffset);
}

TEST_F(LogicalPlanNodeEqualityTest, set) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .unionAll(makePlanBuilder().values({"x", "y"}, rows))
        .planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different operation.
  auto setIntersect = makePlanBuilder()
                          .values({"x", "y"}, rows)
                          .intersect(makePlanBuilder().values({"x", "y"}, rows))
                          .planNode();
  EXPECT_NE(*makeNode(), *setIntersect);
}

TEST_F(LogicalPlanNodeEqualityTest, unnest) {
  auto makeUnnest = [] {
    return makePlanBuilder()
        .emptyValues(ROW("arr", ARRAY(BIGINT())))
        .unnest({Col("arr").unnestAs("elem")}, Ordinality().as("ord"))
        .planNode();
  };

  EXPECT_EQ(*makeUnnest(), *makeUnnest());

  // Different ordinality.
  auto unnestNoOrd = makePlanBuilder()
                         .emptyValues(ROW("arr", ARRAY(BIGINT())))
                         .unnest({Col("arr").unnestAs("elem")})
                         .planNode();
  EXPECT_NE(*makeUnnest(), *unnestNoOrd);

  // Different unnested names.
  auto unnestDifferentNames =
      makePlanBuilder()
          .emptyValues(ROW("arr", ARRAY(BIGINT())))
          .unnest({Col("arr").unnestAs("val")}, Ordinality().as("ord"))
          .planNode();
  EXPECT_NE(*makeUnnest(), *unnestDifferentNames);
}

TEST_F(LogicalPlanNodeEqualityTest, tableWrite) {
  auto type = ROW({"x", "y"}, {BIGINT(), BIGINT()});
  auto makeInput = [&type] {
    return std::make_shared<ValuesNode>("1", type, ValuesNode::Variants{});
  };
  auto xRef = std::make_shared<InputReferenceExpr>(BIGINT(), "x");
  auto yRef = std::make_shared<InputReferenceExpr>(BIGINT(), "y");

  auto makeNode =
      [&](WriteKind kind = WriteKind::kInsert,
          std::string tableName = "t",
          folly::F14FastMap<std::string, std::string> options = {}) {
        return std::make_shared<TableWriteNode>(
            "2",
            makeInput(),
            "hive",
            SchemaTableName{"default", std::move(tableName)},
            kind,
            std::vector<std::string>{"x", "y"},
            std::vector<ExprPtr>{xRef, yRef},
            std::move(options));
      };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different write kind.
  EXPECT_NE(*makeNode(), *makeNode(WriteKind::kCreate));

  // Different table.
  EXPECT_NE(*makeNode(), *makeNode(WriteKind::kInsert, "other"));

  // With options vs without.
  EXPECT_NE(
      *makeNode(),
      *makeNode(WriteKind::kInsert, "t", {{"compression", "zstd"}}));
}

TEST_F(LogicalPlanNodeEqualityTest, sample) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .sample(50.0, SampleNode::SampleMethod::kBernoulli)
        .planNode();
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different percentage.
  auto sampleDifferentPct =
      makePlanBuilder()
          .values({"x", "y"}, rows)
          .sample(25.0, SampleNode::SampleMethod::kBernoulli)
          .planNode();
  EXPECT_NE(*makeNode(), *sampleDifferentPct);

  // Different method.
  auto sampleSystem = makePlanBuilder()
                          .values({"x", "y"}, rows)
                          .sample(50.0, SampleNode::SampleMethod::kSystem)
                          .planNode();
  EXPECT_NE(*makeNode(), *sampleSystem);
}

TEST_F(LogicalPlanNodeEqualityTest, observe) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows](
                      const std::string& name,
                      const std::string& aggregate,
                      const std::string& value) {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .observe(name, {aggregate}, {value})
        .planNode();
  };

  EXPECT_EQ(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("stats", "sum(x) AS s", "s AS v"));
  EXPECT_NE(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("other", "sum(x) AS s", "s AS v"));
  EXPECT_NE(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("stats", "sum(y) AS s", "s AS v"));
  EXPECT_NE(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("stats", "sum(x) AS s", "s + 1 AS v"));
  EXPECT_NE(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("stats", "sum(x) AS t", "t AS v"));
  EXPECT_NE(
      *makeNode("stats", "sum(x) AS s", "s AS v"),
      *makeNode("stats", "sum(x) AS s", "s AS w"));
}

TEST_F(LogicalPlanNodeEqualityTest, output) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeNode = [&rows] {
    return std::make_shared<OutputNode>(
        "2",
        makePlanBuilder().values({"x", "y"}, rows).planNode(),
        std::vector<OutputNode::Entry>{{0, "col_x"}, {1, "col_y"}});
  };

  EXPECT_EQ(*makeNode(), *makeNode());

  // Different entry name.
  auto outputDifferentName = std::make_shared<OutputNode>(
      "2",
      makePlanBuilder().values({"x", "y"}, rows).planNode(),
      std::vector<OutputNode::Entry>{{0, "renamed"}, {1, "col_y"}});
  EXPECT_NE(*makeNode(), *outputDifferentName);

  // Different entry index.
  auto outputDifferentIndex = std::make_shared<OutputNode>(
      "2",
      makePlanBuilder().values({"x", "y"}, rows).planNode(),
      std::vector<OutputNode::Entry>{{1, "col_x"}, {0, "col_y"}});
  EXPECT_NE(*makeNode(), *outputDifferentIndex);
}

TEST_F(LogicalPlanNodeEqualityTest, fixedPoint) {
  using OutputMode = FixedPointNode::OutputMode;
  struct Spec {
    std::string name{"t"};
    std::string next{"n + 1 as n"};
    OutputMode outputMode{OutputMode::kReplace};
    std::string stop{"m >= 10"};
    std::optional<int32_t> maxIterations{100};
    bool failAtBound{false};
    std::vector<std::string> keyColumns;
  };
  auto makeNode = [](const Spec& spec) {
    auto anchor = makePlanBuilder().values(
        ROW("n", BIGINT()), std::vector<Variant>{Variant::row({1LL})});
    auto step = makePlanBuilder()
                    .fixedPointState(spec.name, anchor)
                    .project({spec.next})
                    .planNode();
    LogicalPlanNodePtr convergence;
    if (!spec.stop.empty()) {
      convergence = makePlanBuilder()
                        .fixedPointState(spec.name, anchor)
                        .aggregate({}, {"max(n) as m"})
                        .project({spec.stop})
                        .planNode();
    }
    return std::make_shared<FixedPointNode>(
        "fp",
        spec.name,
        anchor.planNode(),
        step,
        spec.outputMode,
        convergence,
        spec.maxIterations,
        spec.failAtBound,
        spec.keyColumns);
  };

  EXPECT_EQ(*makeNode({}), *makeNode({}));

  EXPECT_NE(*makeNode({}), *makeNode({.name = "u"}));
  EXPECT_NE(*makeNode({}), *makeNode({.next = "n + 2 as n"}));
  EXPECT_NE(*makeNode({}), *makeNode({.outputMode = OutputMode::kAppend}));
  EXPECT_NE(*makeNode({}), *makeNode({.stop = "m >= 20"}));
  EXPECT_NE(*makeNode({}), *makeNode({.stop = ""}));
  EXPECT_NE(*makeNode({}), *makeNode({.maxIterations = 50}));
  EXPECT_NE(*makeNode({}), *makeNode({.maxIterations = std::nullopt}));
  EXPECT_NE(*makeNode({}), *makeNode({.failAtBound = true}));
  EXPECT_NE(*makeNode({}), *makeNode({.keyColumns = {"n"}}));
}

TEST_F(LogicalPlanNodeEqualityTest, graphMatch) {
  auto makeNode = [](std::string_view predicate, std::string_view output) {
    auto context = DuckSql::context();
    auto graph =
        GraphBuilder(context, "g")
            .vertex("T", {"id", "name"})
            .backedBy(
                "t",
                PlanBuilder(context).values(
                    {"id", "name"},
                    std::vector<std::vector<std::string>>{{"1", "'x'"}}),
                {"id"},
                {})
            .build();
    return PlanBuilder(context)
        .startGraphMatch(graph)
        .vertex("a", "T", predicate)
        .project({std::string(output)})
        .endGraphMatch()
        .planNode();
  };

  EXPECT_EQ(*makeNode("a.id > 1", "a.name"), *makeNode("a.id > 1", "a.name"));

  // Different predicate.
  EXPECT_NE(*makeNode("a.id > 1", "a.name"), *makeNode("a.id > 2", "a.name"));

  // Different output.
  EXPECT_NE(*makeNode("a.id > 1", "a.name"), *makeNode("a.id > 1", "a.id"));
}

TEST_F(LogicalPlanNodeEqualityTest, crossKindInequality) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto values = makePlanBuilder().values({"x", "y"}, rows).planNode();
  auto filter =
      makePlanBuilder().values({"x", "y"}, rows).filter("x > 0").planNode();

  EXPECT_NE(*values, *filter);
}

TEST_F(LogicalPlanNodeEqualityTest, selfEquality) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto values = makePlanBuilder().values({"x", "y"}, rows).planNode();

  EXPECT_EQ(*values, *values);
}

TEST_F(LogicalPlanNodeEqualityTest, deepTreeEquality) {
  std::vector<std::vector<std::string>> rows = {{"1", "10"}, {"2", "20"}};
  auto makeTree = [&rows] {
    return makePlanBuilder()
        .values({"x", "y"}, rows)
        .filter("x > 0")
        .project({"x + y as result"})
        .planNode();
  };

  EXPECT_EQ(*makeTree(), *makeTree());

  // Different deep in the tree.
  auto treeDifferentDeep = makePlanBuilder()
                               .values({"x", "y"}, rows)
                               .filter("x > 5")
                               .project({"x + y as result"})
                               .planNode();
  EXPECT_NE(*makeTree(), *treeDifferentDeep);
}

} // namespace
} // namespace facebook::axiom::logical_plan

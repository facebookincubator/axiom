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

#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/GraphBuilder.h"
#include "axiom/logical_plan/GraphMatchBuilder.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "velox/common/serialization/Serializable.h"
#include "velox/core/PlanNode.h"
#include "velox/type/Type.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

class LogicalPlanNodeSerdeTest : public testing::Test {
 protected:
  static constexpr auto kTestConnectorId = "test_connector";

  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    Type::registerSerDe();
    Expr::registerSerDe();
    LogicalPlanNode::registerSerDe();
    // Registered alongside the logical plan serde on purpose. Both populate
    // the same global deserialization registry, and physical node names such
    // as ValuesNode, FilterNode and ProjectNode would collide with the logical
    // ones were the latter not prefixed with "Logical". Registering both here
    // means every round trip in this file also proves the two coexist.
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();
  }

  void SetUp() override {
    context_.connectorContext = connector::makeTestContext("test");
    pool_ = memory::memoryManager()->addLeafPool("test");
    connector_ = std::make_shared<connector::TestConnector>(kTestConnectorId);
    connector_->addTable(
        "test_table",
        ROW({"a", "b", "arr"}, {BIGINT(), VARCHAR(), ARRAY(BIGINT())}));
    connector_->addTable(
        "output_table", ROW({"col_a", "col_b"}, {BIGINT(), VARCHAR()}));
    velox::connector::registerConnector(connector_);
    connector::ConnectorMetadataRegistry::global().insert(
        kTestConnectorId, connector_->metadata());
  }

  void TearDown() override {
    connector::ConnectorMetadataRegistry::global().erase(kTestConnectorId);
    velox::connector::unregisterConnector(kTestConnectorId);
    connector_.reset();
    pool_.reset();
  }

  // Verifies round-trip serialization by comparing toString() outputs.
  void testRoundTrip(const LogicalPlanNodePtr& node, void* context = nullptr) {
    auto serialized = node->serialize();
    auto deserialized =
        ISerializable::deserialize<LogicalPlanNode>(serialized, context);
    ASSERT_NE(deserialized, nullptr);
    EXPECT_EQ(node->toString(), deserialized->toString());
    // Sructural equality verifies the full round trip.
    EXPECT_EQ(*node, *deserialized);
  }

  std::shared_ptr<memory::MemoryPool> pool_;
  std::shared_ptr<connector::TestConnector> connector_;

  PlanBuilder::Context context_{
      std::string(kTestConnectorId),
      std::string(connector::TestConnector::kDefaultSchema)};
};

TEST_F(LogicalPlanNodeSerdeTest, valuesNodeWithVariants) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, valuesNodeWithVectors) {
  auto rowType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  std::vector<Variant> rows = {
      Variant::row({1LL, "foo"}),
      Variant::row({2LL, "bar"}),
      Variant::row({3LL, "baz"}),
  };
  auto vector =
      BaseVector::createFromVariants<RowVector>(rowType, rows, pool_.get());

  auto plan =
      std::make_shared<ValuesNode>("values_0", ValuesNode::Vectors{vector});
  testRoundTrip(plan, pool_.get());
}

TEST_F(LogicalPlanNodeSerdeTest, valuesNodeWithMultipleVectors) {
  auto rowType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});

  // Create first batch
  std::vector<Variant> rows1 = {
      Variant::row({1LL, "foo"}),
      Variant::row({2LL, "bar"}),
  };
  auto vector1 =
      BaseVector::createFromVariants<RowVector>(rowType, rows1, pool_.get());

  // Create second batch
  std::vector<Variant> rows2 = {
      Variant::row({3LL, "baz"}),
  };
  auto vector2 =
      BaseVector::createFromVariants<RowVector>(rowType, rows2, pool_.get());

  auto plan = std::make_shared<ValuesNode>(
      "values_0", ValuesNode::Vectors{vector1, vector2});

  // Verify round-trip preserves batch structure
  auto serialized = plan->serialize();
  auto deserialized =
      ISerializable::deserialize<LogicalPlanNode>(serialized, pool_.get());
  ASSERT_NE(deserialized, nullptr);
  EXPECT_EQ(plan->toString(), deserialized->toString());

  // Verify the batch structure is preserved
  auto deserializedValues = deserialized->as<ValuesNode>();
  ASSERT_TRUE(
      std::holds_alternative<ValuesNode::Vectors>(deserializedValues->data()));
  const auto& vectors =
      std::get<ValuesNode::Vectors>(deserializedValues->data());
  ASSERT_EQ(vectors.size(), 2);
  EXPECT_EQ(vectors[0]->size(), 2);
  EXPECT_EQ(vectors[1]->size(), 1);
}

TEST_F(LogicalPlanNodeSerdeTest, tableScanNode) {
  auto plan =
      PlanBuilder(context_).tableScan("test_table", {"a", "b"}).planNode();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, filterNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .filter("a > 10")
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, projectNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .project({"a", "a + 1 as b"})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, aggregateNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a", "b"}, {BIGINT(), BIGINT()}),
                      std::vector<Variant>{Variant::row({1LL, 2LL})})
                  .aggregate({"a"}, {"sum(b) as total"})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, joinNode) {
  auto right = PlanBuilder().values(
      ROW({"b"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})});

  auto plan =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .innerJoin(right, "a = b")
          .build();
  testRoundTrip(plan);

  auto hinted =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .leftJoin(
              right,
              "a = b",
              {{std::string(JoinNode::kDistribution),
                std::string(JoinNode::kShipLeftKeys)}})
          .build();
  testRoundTrip(hinted);
}

TEST_F(LogicalPlanNodeSerdeTest, joinNodeCrossJoin) {
  auto right = PlanBuilder().values(
      ROW({"b"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})});

  auto plan =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .crossJoin(right)
          .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, lateralJoinNode) {
  auto right = PlanBuilder().values(
      ROW({"b"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})});

  auto plan =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .lateralJoin(right, "a = b", JoinType::kLeft)
          .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, lateralJoinNodeCross) {
  auto right = PlanBuilder().values(
      ROW({"b"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})});

  auto plan =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .lateralJoin(right, std::nullopt, JoinType::kInner)
          .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, vectorSearchNode) {
  auto build = PlanBuilder().values(
      ROW({{"d", VARCHAR()}, {"e", ARRAY(REAL())}}), std::vector<Variant>{});

  for (const auto joinType : {JoinType::kInner, JoinType::kLeft}) {
    for (const auto& hints :
         {std::vector<std::pair<std::string, std::string>>{},
          {{"num_probes", "4"}, {"ivf.nprobe", "4"}}}) {
      SCOPED_TRACE(
          fmt::format(
              "{}, {} hints", JoinTypeName::toName(joinType), hints.size()));
      auto plan = PlanBuilder()
                      .values(
                          ROW(
                              {{"a", BIGINT()},
                               {"b", ARRAY(REAL())},
                               {"c", VARCHAR()}}),
                          std::vector<Variant>{})
                      .vectorSearch(
                          build,
                          "c = d",
                          joinType,
                          {.probeEmbedding = "b",
                           .buildEmbedding = "e",
                           .k = 3,
                           .scoreName = "score",
                           .hints = hints})
                      .build();
      testRoundTrip(plan);
    }
  }

  // A search without a condition or a score.
  testRoundTrip(
      PlanBuilder()
          .values(ROW("b", ARRAY(REAL())), std::vector<Variant>{})
          .vectorSearch(
              build,
              /*condition=*/"",
              JoinType::kInner,
              {.probeEmbedding = "b", .buildEmbedding = "e"})
          .build());
}

TEST_F(LogicalPlanNodeSerdeTest, sortNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .sort({"a ASC NULLS FIRST"})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, limitNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .limit(10, 100)
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, unionAllNode) {
  auto other = PlanBuilder().values(
      ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({2LL})});

  auto plan =
      PlanBuilder()
          .values(
              ROW({"a"}, {BIGINT()}), std::vector<Variant>{Variant::row({1LL})})
          .unionAll(other)
          .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, unnestNode) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test_table", {"arr"})
                  .unnest({Col("arr").unnestAs("elem")})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, unnestNodeWithOrdinality) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test_table", {"arr"})
                  .unnest({Col("arr").unnestAs("elem")}, Ordinality())
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, sampleNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .sample(50.0, SampleNode::SampleMethod::kBernoulli)
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, observeNode) {
  auto plan = PlanBuilder()
                  .values(
                      ROW({"a"}, {BIGINT()}),
                      std::vector<Variant>{Variant::row({123LL})})
                  .observe(
                      "stats",
                      {"count(1) AS n", "sum(a) AS total"},
                      {"n AS rows", "total * 2 AS doubled"})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, tableWriteNode) {
  auto plan = PlanBuilder(context_)
                  .tableScan("test_table", {"a", "b"})
                  .tableWrite(
                      "output_table",
                      WriteKind::kInsert,
                      {"col_a", "col_b"},
                      {"a", "b"},
                      {{"compression", "gzip"}})
                  .build();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, fixedPointNode) {
  auto anchor = PlanBuilder().values(
      ROW("n", BIGINT()), std::vector<Variant>{Variant::row({1LL})});
  auto step =
      PlanBuilder().fixedPointState("t", anchor).project({"n + 1 as n"});
  auto convergence = PlanBuilder()
                         .fixedPointState("t", anchor)
                         .aggregate({}, {"max(n) as m"})
                         .project({"m >= 10"});

  testRoundTrip(PlanBuilder(anchor).recursiveCte("t", step).planNode());
  testRoundTrip(PlanBuilder(anchor)
                    .iterateUntil(
                        "t",
                        step,
                        convergence,
                        /*maxIterations=*/100,
                        /*failAtBound=*/false,
                        /*keyColumns=*/{"n"})
                    .planNode());
  testRoundTrip(PlanBuilder(anchor)
                    .iterate(
                        "t",
                        step,
                        /*numIterations=*/20,
                        /*keyColumns=*/{"n"})
                    .planNode());
}

TEST_F(LogicalPlanNodeSerdeTest, graphMatchNode) {
  auto graph =
      GraphBuilder(context_, "g")
          .vertex("A", {"b", "c"})
          .backedBy("test_table", {"a"}, {"upper(b) AS c"})
          .edge("B", {})
          .backedBy(
              "u",
              PlanBuilder(context_).values(
                  ROW({"s", "d"}, BIGINT()), std::vector<Variant>{}),
              {"s", "d"},
              GraphBuilder::Endpoint{.table = "test_table", .columns = {"s"}},
              GraphBuilder::Endpoint{.table = "test_table", .columns = {"d"}},
              {})
          .build();

  // ANY 2 TRAIL (x IS A WHERE x.c = 'Y')
  //     (q = ACYCLIC -[e IS !B]- (y IS A | %)){0,2} ((z))?
  //   WHERE x.b <> z.b
  auto notB = std::make_shared<GraphLabelNegation>(
      std::make_shared<GraphLabelName>("B"));
  auto aOrAny = std::make_shared<GraphLabelDisjunction>(
      std::vector<GraphLabelExpressionPtr>{
          std::make_shared<GraphLabelName>("A"),
          std::make_shared<GraphLabelWildcard>()});
  auto plan = PlanBuilder(context_)
                  .startGraphMatch(graph)
                  .path("p", GraphPathSelector::any(2), GraphPathMode::kTrail)
                  .vertex("x", "A", "x.c = 'Y'")
                  .startSubpath("q", GraphPathMode::kAcyclic)
                  .anyEdge("e", notB)
                  .vertex("y", aOrAny)
                  .endSubpath()
                  .repeats(0, 2)
                  .startSubpath("")
                  .vertex("z")
                  .endSubpath()
                  .optional()
                  .filter("x.b <> z.b")
                  .project({"x.b", "path_length(p) AS hops"})
                  .endGraphMatch()
                  .planNode();
  testRoundTrip(plan);
}

TEST_F(LogicalPlanNodeSerdeTest, recursiveReferenceNode) {
  auto anchor = PlanBuilder().values(
      ROW({"x", "y"}, {BIGINT(), VARCHAR()}),
      std::vector<Variant>{Variant::row({1LL, "a"})});
  auto ref = PlanBuilder().fixedPointState("cte", anchor).planNode();
  testRoundTrip(ref);
}

// The logical and physical plan serializers share one global registry. This
// checks the physical direction: a velox::core plan still round-trips with the
// logical serde registered. The logical direction is covered by every other
// test here, since SetUpTestSuite registers both.
TEST_F(LogicalPlanNodeSerdeTest, coexistsWithPhysicalPlanSerde) {
  auto rowType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  auto vector = BaseVector::createFromVariants<RowVector>(
      rowType, std::vector<Variant>{Variant::row({1LL, "x"})}, pool_.get());
  // ValuesNode is one of the names the two registries would otherwise fight
  // over.
  core::PlanNodePtr physicalPlan = std::make_shared<core::ValuesNode>(
      "0", std::vector<RowVectorPtr>{vector});

  auto deserialized = ISerializable::deserialize<core::PlanNode>(
      physicalPlan->serialize(), pool_.get());

  ASSERT_NE(deserialized, nullptr);
  EXPECT_NE(
      std::dynamic_pointer_cast<const core::ValuesNode>(deserialized), nullptr);
  EXPECT_EQ(
      physicalPlan->toString(true, true), deserialized->toString(true, true));

  // And a logical plan still resolves to a logical node rather than the
  // physical one of the same shape.
  auto logicalPlan =
      PlanBuilder()
          .values(rowType, std::vector<Variant>{Variant::row({1LL, "x"})})
          .build();
  auto logicalCopy = ISerializable::deserialize<LogicalPlanNode>(
      logicalPlan->serialize(), pool_.get());
  ASSERT_NE(logicalCopy, nullptr);
  EXPECT_EQ(*logicalPlan, *logicalCopy);
}

} // namespace
} // namespace facebook::axiom::logical_plan

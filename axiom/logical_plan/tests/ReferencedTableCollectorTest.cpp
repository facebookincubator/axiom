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

#include "axiom/logical_plan/ReferencedTableCollector.h"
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
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/ConnectorRegistry.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

using ::testing::IsEmpty;
using ::testing::UnorderedElementsAre;

class ReferencedTableCollectorTest : public testing::Test {
 protected:
  static constexpr auto kConnectorId = "test";
  static constexpr auto kOtherConnectorId = "other";
  static constexpr auto kSchema = connector::TestConnector::kDefaultSchema;
  static constexpr auto kOtherSchema = "archive";

  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    context_.connectorContext = connector::makeTestContext("test");
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();

    connector_ = addConnector(kConnectorId);
    otherConnector_ = addConnector(kOtherConnectorId);

    const auto ordersType = ROW({"id", "amount"}, BIGINT());
    connector_->addTable("orders", ordersType);
    connector_->addTable("orders_copy", ordersType);
    connector_->addTable("lineitem", ROW({"id", "quantity"}, BIGINT()));
    connector_->addTable({std::string(kOtherSchema), "orders"}, ordersType);
    otherConnector_->addTable("orders", ordersType);
  }

  void TearDown() override {
    removeConnector(kOtherConnectorId);
    removeConnector(kConnectorId);
    connector_.reset();
    otherConnector_.reset();
  }

  static CatalogSchemaTableName table(
      std::string_view name,
      std::string_view catalogName = kConnectorId,
      std::string_view schema = kSchema) {
    return {
        .catalogName = std::string{catalogName},
        .schemaTableName = {
            .schema = std::string{schema}, .table = std::string{name}}};
  }

  PlanBuilder planBuilder() {
    return PlanBuilder(context_, /*allowAmbiguousOutputNames=*/true);
  }

  // Returns a builder that starts by scanning 'table'.
  PlanBuilder startScan(const std::string& table) {
    return planBuilder().tableScan(table);
  }

  static ReferencedTables collect(const LogicalPlanNodePtr& plan) {
    return ReferencedTableCollector::collect(*plan);
  }

  std::shared_ptr<connector::TestConnector> connector_;
  std::shared_ptr<connector::TestConnector> otherConnector_;

  PlanBuilder::Context context_{
      DuckSql::context(std::string(kConnectorId), std::string(kSchema))};

 private:
  static std::shared_ptr<connector::TestConnector> addConnector(
      std::string_view connectorId) {
    auto connector =
        std::make_shared<connector::TestConnector>(std::string(connectorId));
    velox::connector::ConnectorRegistry::global().insert(
        std::string(connectorId), connector);
    connector::ConnectorMetadataRegistry::global().insert(
        std::string(connectorId), connector->metadata());
    return connector;
  }

  static void removeConnector(std::string_view connectorId) {
    connector::ConnectorMetadataRegistry::global().erase(
        std::string(connectorId));
    velox::connector::ConnectorRegistry::global().erase(
        std::string(connectorId));
  }
};

TEST_F(ReferencedTableCollectorTest, scanIsAnInputTable) {
  auto plan = startScan("orders").build();

  const auto referenced = collect(plan);

  EXPECT_THAT(referenced.inputTables, UnorderedElementsAre(table("orders")));
  EXPECT_FALSE(referenced.outputTable.has_value());
}

TEST_F(ReferencedTableCollectorTest, joinCollectsBothSides) {
  auto plan = startScan("orders")
                  .as("o")
                  .innerJoin(startScan("lineitem").as("l"), "o.id = l.id")
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(table("orders"), table("lineitem")));
}

// The tables that back a property graph are inputs of a plan that matches it.
TEST_F(ReferencedTableCollectorTest, graphMatch) {
  connector_->addTable("t", ROW({"id", "x"}, BIGINT()));
  connector_->addTable("u", ROW({"a", "b", "y"}, BIGINT()));
  auto graph = GraphBuilder(context_, "g")
                   .vertex("V", {"x"})
                   .backedBy("t", {"id"})
                   .edge("E", {"y"})
                   .backedBy("u", "t", {"a"}, "t", {"b"})
                   .build();
  auto plan = planBuilder()
                  .startGraphMatch(graph)
                  .vertex("p")
                  .rightEdge("e")
                  .vertex("q")
                  .project({"q.x", "e.y"})
                  .endGraphMatch()
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables, UnorderedElementsAre(table("t"), table("u")));
}

TEST_F(ReferencedTableCollectorTest, selfJoinCollectsOneTable) {
  auto plan = startScan("orders")
                  .as("o1")
                  .innerJoin(startScan("orders").as("o2"), "o1.id = o2.id")
                  .build();

  EXPECT_THAT(collect(plan).inputTables, UnorderedElementsAre(table("orders")));
}

TEST_F(ReferencedTableCollectorTest, unionCollectsEveryBranchOnce) {
  auto plan = planBuilder()
                  .tableScan("orders", {"id"})
                  .unionAll(planBuilder().tableScan("lineitem", {"id"}))
                  .unionAll(planBuilder().tableScan("orders", {"id"}))
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(table("orders"), table("lineitem")));
}

TEST_F(ReferencedTableCollectorTest, sameTableNameInTwoCatalogsStaysApart) {
  auto plan = startScan("orders")
                  .unionAll(
                      planBuilder().tableScan(
                          std::string(kOtherConnectorId),
                          std::string(kSchema),
                          std::string("orders")))
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(
          table("orders"), table("orders", kOtherConnectorId)));
}

TEST_F(ReferencedTableCollectorTest, sameTableNameInTwoSchemasStaysApart) {
  auto plan = startScan("orders")
                  .unionAll(
                      planBuilder().tableScan(
                          std::string(kOtherSchema), std::string("orders")))
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(
          table("orders"), table("orders", kConnectorId, kOtherSchema)));
}

TEST_F(ReferencedTableCollectorTest, subqueryTableIsAnInputTable) {
  auto plan = startScan("orders")
                  .filter(Exists(Subquery(startScan("lineitem").build())))
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(table("orders"), table("lineitem")));
}

TEST_F(ReferencedTableCollectorTest, lateralJoinRightTableIsAnInputTable) {
  auto plan =
      startScan("orders")
          .lateralJoin(startScan("lineitem"), std::nullopt, JoinType::kInner)
          .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(table("orders"), table("lineitem")));
}

TEST_F(ReferencedTableCollectorTest, fixedPointStepAndConvergenceTables) {
  auto anchor = startScan("orders").project({"id"});
  auto step = planBuilder()
                  .fixedPointState("t", anchor)
                  .as("t")
                  .innerJoin(startScan("lineitem").as("l"), "t.id = l.id")
                  .project({"l.id AS id"});
  auto convergence =
      planBuilder()
          .fixedPointState("t", anchor)
          .as("t")
          .innerJoin(startScan("orders_copy").as("c"), "t.id = c.id")
          .aggregate({}, {"count(*) AS n"})
          .project({"n = 0"});
  auto plan = anchor
                  .iterateUntil(
                      "t",
                      step,
                      convergence,
                      /*maxIterations=*/10,
                      /*failAtBound=*/false,
                      /*keyColumns=*/{})
                  .build();

  EXPECT_THAT(
      collect(plan).inputTables,
      UnorderedElementsAre(
          table("orders"), table("lineitem"), table("orders_copy")));
}

TEST_F(ReferencedTableCollectorTest, insertSeparatesSourceFromTarget) {
  auto plan =
      startScan("orders")
          .tableWrite("orders_copy", WriteKind::kInsert, {"id", "amount"})
          .build();

  const auto referenced = collect(plan);

  EXPECT_THAT(referenced.inputTables, UnorderedElementsAre(table("orders")));
  EXPECT_EQ(referenced.outputTable, table("orders_copy"));
}

TEST_F(ReferencedTableCollectorTest, deleteTargetIsBothReadAndWritten) {
  // Matches what the Presto parser records for DELETE, where the target is
  // scanned to find the rows to remove.
  auto plan = startScan("orders").tableDelete("orders").build();

  const auto referenced = collect(plan);

  EXPECT_THAT(referenced.inputTables, UnorderedElementsAre(table("orders")));
  EXPECT_EQ(referenced.outputTable, table("orders"));
}

TEST_F(ReferencedTableCollectorTest, nestedWrite) {
  const auto writeInLateralJoin = [&]() {
    return startScan("orders").as("o").lateralJoin(
        startScan("lineitem")
            .tableWrite(
                "orders_copy",
                WriteKind::kInsert,
                {"id", "amount"},
                {"id", "quantity"}),
        std::nullopt,
        JoinType::kInner);
  };
  const std::vector<std::pair<std::string, LogicalPlanNodePtr>> plans{
      {"read at the root", writeInLateralJoin().build()},
      {"write at the root",
       writeInLateralJoin()
           .tableWrite(
               "orders",
               WriteKind::kInsert,
               {"id", "amount"},
               {"o.id", "o.amount"})
           .build()},
  };

  for (const auto& [name, plan] : plans) {
    SCOPED_TRACE(name);
    VELOX_ASSERT_USER_THROW(
        collect(plan), "TableWrite must be the root of the plan");
  }
}

TEST_F(ReferencedTableCollectorTest, planWithoutTablesReferencesNothing) {
  auto plan =
      planBuilder()
          .values(
              ROW({"id"}, BIGINT()), std::vector<Variant>{Variant::row({1LL})})
          .build();

  const auto referenced = collect(plan);

  EXPECT_THAT(referenced.inputTables, IsEmpty());
  EXPECT_FALSE(referenced.outputTable.has_value());
}

} // namespace
} // namespace facebook::axiom::logical_plan

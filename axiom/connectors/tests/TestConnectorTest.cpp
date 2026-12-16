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

#include "axiom/connectors/tests/TestConnector.h"
#include <folly/coro/BlockingWait.h>
#include "axiom/common/SchemaTableName.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/session/BaseSession.h"

#include <folly/coro/GtestHelpers.h>
#include <folly/init/Init.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <numeric>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/expression/Expr.h"
#include "velox/type/Type.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::axiom::connector {
namespace {

using namespace facebook::velox;

class TestConnectorTest : public ::testing::Test, public test::VectorTestBase {
 protected:
  static const inline std::string kDefaultSchema{TestConnector::kDefaultSchema};

  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    connector_ = std::make_shared<TestConnector>("test");
    velox::connector::registerConnector(connector_);
    ConnectorMetadataRegistry::global().insert(
        connector_->connectorId(), connector_->metadata());
    metadata_ = connector_->metadata();
  }

  void TearDown() override {
    metadata_.reset();
    ConnectorMetadataRegistry::global().erase(connector_->connectorId());
    velox::connector::unregisterConnector(connector_->connectorId());
  }

  ConnectorSessionPtr makeSession(bool validateTableVersions = false) {
    return makeTestContext(
               "test",
               "test",
               {{connector_->connectorId(),
                 {{TestConfigProvider::kValidateTableVersions,
                   validateTableVersions ? "true" : "false"}}}})
        ->sessionFor(connector_->connectorId());
  }

  std::shared_ptr<TestConnector> connector_;
  std::shared_ptr<ConnectorMetadata> metadata_;
};

TEST_F(TestConnectorTest, connectorRegister) {
  const auto connectorId = "registration-test";
  VELOX_ASSERT_THROW(
      velox::connector::getConnector(connectorId),
      "Connector with ID is not registered: registration-test");

  auto connector = std::make_shared<TestConnector>(connectorId);
  EXPECT_EQ(connector->connectorId(), connectorId);

  registerConnector(connector);
  EXPECT_EQ(ConnectorMetadataRegistry::tryGet(connectorId), nullptr);

  ConnectorMetadataRegistry::global().insert(
      connectorId, connector->metadata());
  EXPECT_EQ(velox::connector::getConnector(connectorId).get(), connector.get());
  EXPECT_NE(ConnectorMetadataRegistry::tryGet(connectorId), nullptr);

  ConnectorMetadataRegistry::global().erase(connectorId);
  velox::connector::unregisterConnector(connectorId);
  VELOX_ASSERT_THROW(
      velox::connector::getConnector(connectorId),
      "Connector with ID is not registered: registration-test");
}

TEST_F(TestConnectorTest, table) {
  auto schema = ROW({{"a", INTEGER()}, {"b", VARCHAR()}});
  auto testTable = connector_->addTable("table", schema);
  auto table = metadata_->findTable({kDefaultSchema, "table"});
  EXPECT_NE(table, nullptr);
  EXPECT_EQ(table->name(), (SchemaTableName{kDefaultSchema, "table"}));
  EXPECT_EQ(table->numRows(), 0);
  EXPECT_EQ(table->columnMap().size(), 3);
  EXPECT_TRUE(table->columnMap().contains("a"));
  EXPECT_TRUE(table->columnMap().contains("b"));
  EXPECT_TRUE(table->columnMap().contains(TestTable::kRowId));
  EXPECT_TRUE(table->columnMap().at(TestTable::kRowId)->hidden());
  EXPECT_EQ(
      table->rowIdColumns(WriteKind::kDelete),
      std::vector<std::string>{std::string{TestTable::kRowId}});

  auto vector = makeRowVector(
      {makeFlatVector<int>({0, 1, 2}),
       makeFlatVector<StringView>({"a", "b", "c"})});
  connector_->appendData("table", vector);
  EXPECT_EQ(table->numRows(), 3);

  connector_->appendData(
      "table",
      makeRowVector(
          {makeFlatVector<int>({3, 4}),
           makeFlatVector<StringView>({"d", "e"})}));
  EXPECT_EQ(table->numRows(), 5);
  ASSERT_EQ(testTable->data().size(), 2);
  std::vector<int64_t> rowIds;
  for (const auto& batch : testTable->data()) {
    const auto* rowIdVector = batch->childAt(2)->asFlatVector<int64_t>();
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      rowIds.push_back(rowIdVector->valueAt(i));
    }
  }
  EXPECT_THAT(rowIds, testing::ElementsAre(0, 1, 2, 3, 4));
  EXPECT_EQ(
      testTable->deleteRows(folly::F14FastSet<int64_t>{1}, std::nullopt), 1);
  connector_->appendData(
      "table",
      makeRowVector(
          {makeFlatVector<int>({5}), makeFlatVector<StringView>({"f"})}));
  EXPECT_EQ(table->numRows(), 5);
  EXPECT_EQ(
      testTable->data().back()->childAt(2)->asFlatVector<int64_t>()->valueAt(0),
      5);

  vector = makeRowVector({makeFlatVector<int>({0, 1, 2})});
  VELOX_ASSERT_THROW(
      connector_->appendData("table", vector),
      "appended data type ROW<c0:INTEGER> must match table type ROW<a:INTEGER,b:VARCHAR>");

  connector_->addTable("noschema", velox::ROW({}));
  table = metadata_->findTable({kDefaultSchema, "noschema"});
  EXPECT_NE(table, nullptr);
  EXPECT_EQ(table->numRows(), 0);
  EXPECT_EQ(table->columnMap().size(), 1);
  EXPECT_TRUE(table->columnMap().contains(TestTable::kRowId));

  VELOX_ASSERT_THROW(
      folly::coro::blockingWait(metadata_->co_addColumn(
          makeSession(),
          {kDefaultSchema, "noschema"},
          {.name = std::string{TestTable::kRowId}, .type = BIGINT()},
          /*ifTableExists=*/false,
          /*ifNotExists=*/false,
          /*explain=*/false)),
      "Column already exists");
  EXPECT_EQ(metadata_->findTable({kDefaultSchema, "noschema"}), table);

  VELOX_ASSERT_THROW(
      connector_->addTable(
          "reserved-visible", ROW(std::string{TestTable::kRowId}, BIGINT())),
      "Table schema declares reserved column: $row_id");
  VELOX_ASSERT_THROW(
      connector_->addTable(
          "reserved-hidden",
          ROW({"a"}, INTEGER()),
          ROW(std::string{TestTable::kRowId}, BIGINT())),
      "Hidden columns declare reserved column: $row_id");

  table = metadata_->findTable({kDefaultSchema, "notable"});
  EXPECT_EQ(table, nullptr);
}

TEST_F(TestConnectorTest, columnHandle) {
  auto schema = ROW({{"a", INTEGER()}, {"b", VARCHAR()}});
  connector_->addTable("table", schema);

  auto table = metadata_->findTable({kDefaultSchema, "table"});
  auto& layout = *table->primaryLayout();

  auto columnHandle = layout.createColumnHandle(/*session=*/nullptr, "a");
  EXPECT_NE(columnHandle, nullptr);

  auto testColumnHandle =
      std::dynamic_pointer_cast<const TestColumnHandle>(columnHandle);
  EXPECT_NE(testColumnHandle, nullptr);
  EXPECT_EQ(testColumnHandle->name(), "a");
  EXPECT_EQ(testColumnHandle->type()->kind(), TypeKind::INTEGER);
}

CO_TEST_F(TestConnectorTest, splitManager) {
  auto schema = ROW({"a"}, {INTEGER()});
  auto table = connector_->addTable("test_table", schema);

  auto vector = makeRowVector({makeFlatVector<int>({1})});
  constexpr size_t kNumSplits = 1024;
  for (size_t i = 0; i < kNumSplits; ++i) {
    connector_->appendData("test_table", vector);
  }

  auto& layout = *table->primaryLayout();

  auto splitManager = metadata_->splitManager();
  EXPECT_NE(splitManager, nullptr);

  auto evaluator =
      std::make_unique<exec::SimpleExpressionEvaluator>(nullptr, nullptr);
  std::vector<velox::connector::ColumnHandlePtr> columns;
  columns.push_back(layout.createColumnHandle(nullptr, "a"));
  std::vector<core::TypedExprPtr> empty;
  std::vector<int32_t> rejectedFilterIndices;
  auto session = makeSession();
  auto readHandle = layout.createReadHandle(
      session,
      /*tableReferenceId=*/0,
      std::move(columns),
      *evaluator,
      empty,
      rejectedFilterIndices);

  auto partitions =
      co_await splitManager->co_listPartitions(session, readHandle, *evaluator);
  auto splitSource = splitManager->getSplitSource(
      session,
      readHandle,
      partitions,
      /*partitionType=*/nullptr,
      /*samplePercentage=*/std::nullopt);
  EXPECT_NE(splitSource, nullptr);

  std::vector<std::shared_ptr<velox::connector::ConnectorSplit>> splits;
  while (true) {
    auto batch = co_await splitSource->co_getSplits(/*maxSplitCount=*/1000);
    for (auto& split : batch.splits) {
      splits.push_back(std::move(split.connectorSplit));
    }
    if (batch.noMoreSplits) {
      break;
    }
  }
  co_await splitSource->co_close();
  EXPECT_EQ(splits.size(), kNumSplits);
  for (size_t i = 0; i < kNumSplits; ++i) {
    auto split = std::dynamic_pointer_cast<TestConnectorSplit>(splits[i]);
    EXPECT_NE(split, nullptr);
    EXPECT_EQ(split->index(), i);
  }
}

TEST_F(TestConnectorTest, splits) {
  auto split = std::make_shared<velox::connector::ConnectorSplit>(
      connector_->connectorId());
  EXPECT_EQ(split->connectorId, connector_->connectorId());
}

TEST_F(TestConnectorTest, dataSink) {
  auto schema = ROW({"a"}, {INTEGER()});
  auto table = connector_->addTable("table", schema);
  EXPECT_EQ(table->numRows(), 0);

  auto emptyConfig = std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{});
  auto connectorQueryCtx =
      std::make_unique<velox::connector::ConnectorQueryCtx>(
          pool_.get(),
          pool_.get(),
          emptyConfig.get(),
          /*spillConfig=*/nullptr,
          velox::common::PrefixSortConfig{},
          /*expressionEvaluator=*/nullptr,
          /*cache=*/nullptr,
          "test-query",
          "test-task",
          "test-plan-node",
          /*driverId=*/0,
          /*sessionTimezone=*/"UTC");

  // Writes 'vectors' through a data sink of a new INSERT and returns the
  // INSERT's handle.
  const auto write = [&](const std::vector<RowVectorPtr>& vectors) {
    auto handle = connector_->metadata()->beginWrite(
        makeSession(), table, WriteKind::kInsert, /*explain=*/false);
    auto dataSink = connector_->createDataSink(
        schema,
        handle->veloxHandle(),
        connectorQueryCtx.get(),
        velox::connector::CommitStrategy::kNoCommit);
    for (const auto& vector : vectors) {
      dataSink->appendData(vector);
    }
    EXPECT_TRUE(dataSink->finish());
    EXPECT_TRUE(dataSink->close().empty());
    return handle;
  };

  // The rows become visible when the INSERT commits.
  auto handle = write(
      {makeRowVector({makeFlatVector<int>({0, 1, 2})}),
       makeRowVector({makeFlatVector<int>({3, 4})}),
       nullptr});
  EXPECT_EQ(table->numRows(), 0);
  connector_->metadata()
      ->finishWrite(makeSession(), handle, /*writeResults=*/{}, nullptr, {})
      .get();
  EXPECT_EQ(table->numRows(), 5);

  // An aborted INSERT adds no rows.
  handle = write({makeRowVector({makeFlatVector<int>({5})})});
  connector_->metadata()->abortWrite(makeSession(), handle).get();
  EXPECT_EQ(table->numRows(), 5);

  auto deleteSink = connector_->createDataSink(
      ROW(std::string{TestTable::kRowId}, BIGINT()),
      std::make_shared<TestDeleteTableHandle>(
          SchemaTableName{std::string(TestConnector::kDefaultSchema), "table"}),
      connectorQueryCtx.get(),
      velox::connector::CommitStrategy::kNoCommit);
  deleteSink->appendData(makeRowVector(
      {std::string{TestTable::kRowId}}, {makeFlatVector<int64_t>({1, 3})}));
  EXPECT_EQ(table->numRows(), 5);
  EXPECT_TRUE(deleteSink->finish());
  EXPECT_EQ(deleteSink->close(), std::vector<std::string>{"1,3"});
  EXPECT_EQ(table->numRows(), 5);
}

TEST_F(TestConnectorTest, dataSource) {
  auto schema = ROW({"a", "b"}, {INTEGER(), VARCHAR()});
  auto table = connector_->addTable("table", schema);
  auto& layout = *table->primaryLayout();

  std::vector<velox::connector::ColumnHandlePtr> columns;
  columns.push_back(layout.createColumnHandle(/*session=*/nullptr, "a"));
  columns.push_back(layout.createColumnHandle(/*session=*/nullptr, "b"));
  columns.push_back(layout.createColumnHandle(
      /*session=*/nullptr, std::string{TestTable::kRowId}));

  auto evaluator =
      std::make_unique<exec::SimpleExpressionEvaluator>(nullptr, nullptr);
  std::vector<core::TypedExprPtr> empty;
  std::vector<int32_t> rejectedFilterIndices;
  auto session = makeSession();
  auto readHandle = layout.createReadHandle(
      session,
      /*tableReferenceId=*/0,
      std::move(columns),
      *evaluator,
      empty,
      rejectedFilterIndices);

  auto vector1 = makeRowVector(
      {makeFlatVector<int>({0, 1}), makeFlatVector<StringView>({"a", "b"})});
  connector_->appendData("table", vector1);
  auto vector2 = makeRowVector(
      {makeFlatVector<int>({3, 4}), makeFlatVector<StringView>({"d", "e"})});
  connector_->appendData("table", vector2);

  velox::connector::ColumnHandleMap handleMap;
  handleMap.emplace("a", layout.createColumnHandle(/*session=*/nullptr, "a"));
  handleMap.emplace("b", layout.createColumnHandle(/*session=*/nullptr, "b"));
  handleMap.emplace(
      TestTable::kRowId,
      layout.createColumnHandle(
          /*session=*/nullptr, std::string{TestTable::kRowId}));
  auto outputType =
      ROW({"a", "b", std::string{TestTable::kRowId}},
          {INTEGER(), VARCHAR(), BIGINT()});
  auto dataSource = std::make_shared<TestDataSource>(
      outputType, std::move(handleMap), table, pool());
  EXPECT_EQ(dataSource->getCompletedRows(), 0);

  auto split0 =
      std::make_shared<TestConnectorSplit>(connector_->connectorId(), 0);
  dataSource->addSplit(split0);

  velox::ContinueFuture future;
  auto result = dataSource->next(0, future);
  EXPECT_TRUE(result.has_value());
  EXPECT_EQ(result.value()->size(), 2);
  EXPECT_EQ(dataSource->getCompletedRows(), 2);
  test::assertEqualVectors(
      makeRowVector(
          {vector1->childAt(0),
           vector1->childAt(1),
           makeFlatVector<int64_t>({0, 1})}),
      result.value());

  result = dataSource->next(0, future);
  EXPECT_TRUE(result.has_value());
  EXPECT_EQ(result.value(), nullptr);

  auto split1 =
      std::make_shared<TestConnectorSplit>(connector_->connectorId(), 1);
  dataSource->addSplit(split1);

  result = dataSource->next(0, future);
  EXPECT_TRUE(result.has_value());
  EXPECT_EQ(result.value()->size(), 2);
  EXPECT_EQ(dataSource->getCompletedRows(), 4);
  test::assertEqualVectors(
      makeRowVector(
          {vector2->childAt(0),
           vector2->childAt(1),
           makeFlatVector<int64_t>({2, 3})}),
      result.value());

  result = dataSource->next(0, future);
  EXPECT_TRUE(result.has_value());
  EXPECT_EQ(result.value(), nullptr);
}

TEST_F(TestConnectorTest, testColumnHandleCreation) {
  auto columnHandle = std::make_shared<TestColumnHandle>("col", INTEGER());
  EXPECT_EQ(columnHandle->name(), "col");
  EXPECT_EQ(columnHandle->type()->kind(), TypeKind::INTEGER);
}

TEST_F(TestConnectorTest, tableLayout) {
  auto schema = ROW({"a", "b"}, {INTEGER(), VARCHAR()});
  auto table = connector_->addTable("table", schema);

  auto& layout = *table->primaryLayout();
  EXPECT_EQ(layout.label(), "table");

  const auto& columnMap = table->columnMap();
  EXPECT_NE(columnMap.find("a"), columnMap.end());
  EXPECT_NE(columnMap.find("b"), columnMap.end());

  auto col1 = layout.findColumn("a");
  EXPECT_NE(col1, nullptr);
  EXPECT_EQ(col1->name(), "a");
  EXPECT_EQ(col1->type()->kind(), TypeKind::INTEGER);

  auto col2 = layout.findColumn("b");
  EXPECT_NE(col2, nullptr);
  EXPECT_EQ(col2->name(), "b");
  EXPECT_EQ(col2->type()->kind(), TypeKind::VARCHAR);

  auto nonExistent = layout.findColumn("nonexistent");
  EXPECT_EQ(nonExistent, nullptr);
}

// Verifies that addData computes per-column statistics incrementally.
TEST_F(TestConnectorTest, addDataStats) {
  auto table = connector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  connector_->appendData(
      "t",
      makeRowVector(
          {makeFlatVector<int64_t>({10, 20, 30}),
           makeFlatVector<int64_t>({1, 1, 2}),
           makeNullConstant(TypeKind::BIGINT, 3)}));

  EXPECT_EQ(table->numRows(), 3);

  {
    SCOPED_TRACE("column a");
    auto* column = table->findColumn("a");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_EQ(stats->numDistinct, 3);
    EXPECT_EQ(stats->min, Variant(10LL));
    EXPECT_EQ(stats->max, Variant(30LL));
  }

  {
    SCOPED_TRACE("column b");
    auto* column = table->findColumn("b");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_EQ(stats->numDistinct, 2);
    EXPECT_EQ(stats->min, Variant(1LL));
    EXPECT_EQ(stats->max, Variant(2LL));
  }

  {
    SCOPED_TRACE("column c - all nulls");
    auto* column = table->findColumn("c");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 0);
    EXPECT_EQ(stats->nullPct, 100);
    EXPECT_FALSE(stats->nonNull);
    EXPECT_EQ(stats->numDistinct, 0);
    EXPECT_FALSE(stats->min.has_value());
    EXPECT_FALSE(stats->max.has_value());
  }
}

// Verifies incremental stat computation across multiple addData calls.
TEST_F(TestConnectorTest, addDataStatsMultipleBatches) {
  auto table = connector_->addTable("t", ROW("a", BIGINT()));

  connector_->appendData(
      "t", makeRowVector({makeFlatVector<int64_t>({10, 20})}));
  connector_->appendData(
      "t", makeRowVector({makeFlatVector<int64_t>({20, 30})}));

  EXPECT_EQ(table->numRows(), 4);

  auto* column = table->findColumn("a");
  ASSERT_NE(column, nullptr);
  auto* stats = column->stats();
  ASSERT_NE(stats, nullptr);
  EXPECT_EQ(stats->numValues, 4);
  EXPECT_EQ(stats->nullPct, 0);
  EXPECT_TRUE(stats->nonNull);
  // 20 appears in both batches, so numDistinct should be 3.
  EXPECT_EQ(stats->numDistinct, 3);
  EXPECT_EQ(stats->min, Variant(10LL));
  EXPECT_EQ(stats->max, Variant(30LL));
}

// Verifies null statistics.
TEST_F(TestConnectorTest, addDataStatsWithNulls) {
  auto table = connector_->addTable("t", ROW("a", BIGINT()));

  connector_->appendData(
      "t",
      makeRowVector({makeNullableFlatVector<int64_t>(
          {10, std::nullopt, 30, std::nullopt})}));

  auto* column = table->findColumn("a");
  ASSERT_NE(column, nullptr);
  auto* stats = column->stats();
  ASSERT_NE(stats, nullptr);
  EXPECT_EQ(stats->numValues, 2);
  EXPECT_EQ(stats->nullPct, 50);
  EXPECT_FALSE(stats->nonNull);
  EXPECT_EQ(stats->numDistinct, 2);
  EXPECT_EQ(stats->min, Variant(10LL));
  EXPECT_EQ(stats->max, Variant(30LL));
}

// Verifies VARCHAR stats including maxLength.
TEST_F(TestConnectorTest, addDataStatsVarchar) {
  auto table = connector_->addTable("t", ROW({"a", "b"}, VARCHAR()));

  connector_->appendData(
      "t",
      makeRowVector(
          {makeFlatVector<std::string>({"abc", "z", "hello"}),
           makeFlatVector<std::string>({"", "", ""})}));

  {
    SCOPED_TRACE("non-empty strings");
    auto* column = table->findColumn("a");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_EQ(stats->numDistinct, 3);
    EXPECT_EQ(stats->min, Variant("abc"));
    EXPECT_EQ(stats->max, Variant("z"));
    EXPECT_EQ(stats->maxLength, 5); // "hello" has 5 bytes
  }

  {
    SCOPED_TRACE("empty strings");
    auto* column = table->findColumn("b");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_EQ(stats->numDistinct, 1);
    EXPECT_EQ(stats->min, Variant(""));
    EXPECT_EQ(stats->max, Variant(""));
    EXPECT_EQ(stats->maxLength, 0);
  }
}

// Verifies ARRAY stats: maxLength only, no numDistinct or min/max.
TEST_F(TestConnectorTest, addDataStatsArray) {
  auto table = connector_->addTable("t", ROW({"a", "b"}, ARRAY(BIGINT())));

  connector_->appendData(
      "t",
      makeRowVector(
          {makeArrayVector<int64_t>({{1, 2, 3}, {4}, {5, 6}}),
           makeArrayVector<int64_t>({{}, {}, {}})}));

  {
    SCOPED_TRACE("non-empty arrays");
    auto* column = table->findColumn("a");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_FALSE(stats->numDistinct.has_value());
    EXPECT_FALSE(stats->min.has_value());
    EXPECT_FALSE(stats->max.has_value());
    EXPECT_EQ(stats->maxLength, 3); // {1, 2, 3} has 3 elements
  }

  {
    SCOPED_TRACE("empty arrays");
    auto* column = table->findColumn("b");
    ASSERT_NE(column, nullptr);
    auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->numValues, 3);
    EXPECT_EQ(stats->nullPct, 0);
    EXPECT_TRUE(stats->nonNull);
    EXPECT_FALSE(stats->numDistinct.has_value());
    EXPECT_FALSE(stats->min.has_value());
    EXPECT_FALSE(stats->max.has_value());
    EXPECT_EQ(stats->maxLength, 0);
  }
}

// Verifies MAP stats: maxLength only, no numDistinct or min/max.
TEST_F(TestConnectorTest, addDataStatsMap) {
  auto table = connector_->addTable("t", ROW("m", MAP(BIGINT(), VARCHAR())));

  connector_->appendData(
      "t",
      makeRowVector({makeMapVector<int64_t, std::string>({
          {{1, "a"}, {2, "b"}},
          {{3, "c"}},
      })}));

  auto* column = table->findColumn("m");
  ASSERT_NE(column, nullptr);
  auto* stats = column->stats();
  ASSERT_NE(stats, nullptr);
  EXPECT_EQ(stats->numValues, 2);
  EXPECT_EQ(stats->nullPct, 0);
  EXPECT_TRUE(stats->nonNull);
  EXPECT_FALSE(stats->numDistinct.has_value());
  EXPECT_FALSE(stats->min.has_value());
  EXPECT_FALSE(stats->max.has_value());
  EXPECT_EQ(stats->maxLength, 2); // first map has 2 entries
}

// Verifies that setStats and addData cannot be used on the same table.
TEST_F(TestConnectorTest, addDataAndSetStatsMutualExclusion) {
  {
    SCOPED_TRACE("setStats then addData");
    auto table = connector_->addTable("t1", ROW("a", BIGINT()));
    table->setStats(100, {{"a", {.numDistinct = 50}}});
    VELOX_ASSERT_THROW(
        connector_->appendData(
            "t1", makeRowVector({makeFlatVector<int64_t>({1})})),
        "Cannot use both setStats and addData on table");
  }

  {
    SCOPED_TRACE("addData then setStats");
    auto table = connector_->addTable("t2", ROW("a", BIGINT()));
    connector_->appendData("t2", makeRowVector({makeFlatVector<int64_t>({1})}));
    VELOX_ASSERT_THROW(
        table->setStats(100, {{"a", {.numDistinct = 50}}}),
        "Cannot use both setStats and addData on table");
  }
}

namespace {

std::vector<uint32_t> referenceBucketIds(
    const velox::RowVectorPtr& input,
    const std::vector<velox::column_index_t>& channels,
    int32_t numBuckets) {
  velox::exec::HashPartitionFunctionSpec spec(
      asRowType(input->type()), channels, /*constValues=*/{});
  std::vector<uint32_t> bucketIds;
  if (auto single = spec.create(numBuckets, /*localExchange=*/false)
                        ->partition(*input, bucketIds);
      single.has_value()) {
    bucketIds.assign(input->size(), single.value());
  }
  return bucketIds;
}

ConnectorReadHandlePtr makeReadHandle(
    const TableLayout& layout,
    const std::vector<std::string>& columnNames,
    const ConnectorSessionPtr& session) {
  auto evaluator =
      std::make_unique<exec::SimpleExpressionEvaluator>(nullptr, nullptr);
  std::vector<velox::connector::ColumnHandlePtr> columns;
  columns.reserve(columnNames.size());
  for (const auto& name : columnNames) {
    columns.push_back(layout.createColumnHandle(nullptr, name));
  }
  std::vector<core::TypedExprPtr> empty;
  std::vector<int32_t> rejectedFilterIndices;
  return layout.createReadHandle(
      session,
      /*tableReferenceId=*/0,
      std::move(columns),
      *evaluator,
      empty,
      rejectedFilterIndices);
}

} // namespace

TEST_F(TestConnectorTest, createReadHandleWrapsVeloxHandle) {
  auto table = connector_->addTable("table", ROW({"a"}, {INTEGER()}));
  auto session = makeSession();
  auto readHandle = makeReadHandle(*table->primaryLayout(), {"a"}, session);
  ASSERT_NE(readHandle, nullptr);
  const auto& veloxHandle = readHandle->veloxHandle();
  EXPECT_EQ(
      veloxHandle->asChecked<TestTableHandle>()->schemaTableName(),
      table->name());
  EXPECT_EQ(readHandle->toString(), veloxHandle->toString());
}

TEST_F(TestConnectorTest, unversionedTable) {
  auto session = makeSession(true);
  ASSERT_NE(session->queryStateAs<ConnectorQueryState>(), nullptr);

  auto table = connector_->addTable("u", ROW("a", BIGINT()));
  EXPECT_EQ(table->version(), std::nullopt);
  makeReadHandle(*table->primaryLayout(), {"a"}, session);
  table->addData(makeRowVector({makeFlatVector<int64_t>({3})}));
  makeReadHandle(*table->primaryLayout(), {"a"}, session);
  EXPECT_EQ(table->version(), std::nullopt);
  EXPECT_EQ(table->deleteRows({0}, std::nullopt), 1);
  EXPECT_EQ(table->version(), std::nullopt);
}

TEST_F(TestConnectorTest, versionAdvances) {
  auto table =
      connector_->addTable("t", ROW("a", BIGINT()), {{"versioned", true}});
  const auto initial = table->version();
  ASSERT_TRUE(initial.has_value());
  EXPECT_EQ(initial->dataVersion, 0);

  table->addData(makeRowVector({makeFlatVector<int64_t>({1, 2})}));
  const auto appended = table->version();
  ASSERT_TRUE(appended.has_value());
  EXPECT_EQ(appended->tableId, initial->tableId);
  EXPECT_EQ(appended->dataVersion, initial->dataVersion + 1);

  EXPECT_EQ(table->deleteRows({9}, appended), 0);
  EXPECT_EQ(table->version(), appended);

  EXPECT_EQ(table->deleteRows({0}, appended), 1);
  const auto deleted = table->version();
  ASSERT_TRUE(deleted.has_value());
  EXPECT_EQ(deleted->tableId, initial->tableId);
  EXPECT_EQ(deleted->dataVersion, appended->dataVersion + 1);
}

TEST_F(TestConnectorTest, staleDelete) {
  auto table =
      connector_->addTable("t", ROW("a", BIGINT()), {{"versioned", true}});
  table->addData(makeRowVector({makeFlatVector<int64_t>({1, 2})}));
  const auto planned = table->version();
  EXPECT_EQ(table->deleteRows({0}, planned), 1);
  const auto deleted = table->version();

  VELOX_ASSERT_THROW(
      table->deleteRows({1}, planned), "DELETE target changed after planning");
  EXPECT_EQ(table->version(), deleted);
  EXPECT_EQ(table->numRows(), 1);

  EXPECT_EQ(table->deleteRows({1}, std::nullopt), 1);
  EXPECT_EQ(table->numRows(), 0);
}

// One query rejects two planning observations of different table versions.
TEST_F(TestConnectorTest, versionConsistency) {
  auto session = makeSession(true);
  auto uncheckedSession = makeSession(false);
  ASSERT_NE(session->queryStateAs<ConnectorQueryState>(), nullptr);
  EXPECT_EQ(uncheckedSession->queryStateAs<ConnectorQueryState>(), nullptr);
  auto table =
      connector_->addTable("t", ROW("a", BIGINT()), {{"versioned", true}});
  makeReadHandle(*table->primaryLayout(), {"a"}, session);
  makeReadHandle(*table->primaryLayout(), {"a"}, uncheckedSession);
  table->addData(makeRowVector({makeFlatVector<int64_t>({1})}));

  VELOX_ASSERT_THROW(
      makeReadHandle(*table->primaryLayout(), {"a"}, session),
      "Table changed during planning");
  makeReadHandle(*table->primaryLayout(), {"a"}, uncheckedSession);
  auto independentSession = makeSession(true);
  makeReadHandle(*table->primaryLayout(), {"a"}, independentSession);
}

CO_TEST_F(TestConnectorTest, bucketedTable) {
  constexpr int32_t kNumBuckets = 4;
  auto schema = ROW({"key"}, {BIGINT()});
  auto table = connector_->addTable(
      "bucketed", schema, velox::ROW({}), TestBucketSpec{{"key"}, kNumBuckets});

  std::vector<int64_t> keys(32);
  std::iota(keys.begin(), keys.end(), 0);
  auto input = makeRowVector({makeFlatVector<int64_t>(keys)});
  connector_->appendData("bucketed", input);

  const auto expected = referenceBucketIds(input, {0}, kNumBuckets);
  EXPECT_EQ(table->data().size(), table->dataBucketIds().size());
  for (size_t i = 0; i < table->data().size(); ++i) {
    const auto firstKey =
        table->data()[i]->childAt(0)->as<SimpleVector<int64_t>>()->valueAt(0);
    EXPECT_EQ(expected[firstKey], table->dataBucketIds()[i]);
  }

  auto* splitManager = metadata_->splitManager();
  auto session = makeSession();
  auto readHandle = makeReadHandle(*table->primaryLayout(), {"key"}, session);
  exec::SimpleExpressionEvaluator evaluator{nullptr, nullptr};
  auto partitions =
      co_await splitManager->co_listPartitions(session, readHandle, evaluator);
  EXPECT_EQ(partitions.size(), kNumBuckets);

  // Pass a non-null partitionType with numPartitions < numBuckets so the
  // connector folds buckets into groups and tags each Split with
  // remotePartition.
  constexpr int32_t kNumGroups = 2;
  auto partitionType = std::make_shared<TestPartitionType>(
      kNumGroups, std::vector<TypePtr>{BIGINT()}, schema);
  auto source = splitManager->getSplitSource(
      session,
      readHandle,
      partitions,
      partitionType,
      /*samplePercentage=*/std::nullopt);
  std::vector<int32_t> observedRemotePartitions;
  while (true) {
    auto batch = co_await source->co_getSplits(/*maxSplitCount=*/16);
    for (const auto& split : batch.splits) {
      CO_ASSERT_TRUE(split.remotePartition.has_value());
      EXPECT_GE(*split.remotePartition, 0);
      EXPECT_LT(*split.remotePartition, kNumGroups);
      auto testSplit = std::dynamic_pointer_cast<const TestConnectorSplit>(
          split.connectorSplit);
      CO_ASSERT_NE(testSplit, nullptr);
      const auto bucket = table->dataBucketIds()[testSplit->index()];
      EXPECT_EQ(*split.remotePartition, bucket % kNumGroups);
      CO_ASSERT_TRUE(split.groupId.has_value());
      EXPECT_EQ(*split.groupId, bucket % kNumGroups);
      observedRemotePartitions.push_back(*split.remotePartition);
    }
    if (batch.noMoreSplits) {
      break;
    }
  }
  co_await source->co_close();
  EXPECT_FALSE(observedRemotePartitions.empty());
}

TEST_F(TestConnectorTest, bucketedTableNonExistentBucketColumn) {
  VELOX_ASSERT_THROW(
      connector_->addTable(
          "bad_bucket_col",
          ROW({"a"}, {BIGINT()}),
          velox::ROW({}),
          TestBucketSpec{{"missing"}, 4}),
      "Bucket column does not exist: missing");
}

CO_TEST_F(TestConnectorTest, bucketedTableNumBucketsExceedsNumRows) {
  constexpr int32_t kNumBuckets = 16;
  constexpr int32_t kNumRows = 4;
  auto schema = ROW({"key"}, {BIGINT()});
  auto table = connector_->addTable(
      "sparse", schema, velox::ROW({}), TestBucketSpec{{"key"}, kNumBuckets});

  auto input = makeRowVector({makeFlatVector<int64_t>({0, 1, 2, 3})});
  connector_->appendData("sparse", input);

  EXPECT_LE(table->data().size(), kNumRows);
  EXPECT_EQ(table->data().size(), table->dataBucketIds().size());
  for (const auto& vector : table->data()) {
    EXPECT_GT(vector->size(), 0);
  }

  auto session = makeSession();
  auto readHandle = makeReadHandle(*table->primaryLayout(), {"key"}, session);
  exec::SimpleExpressionEvaluator evaluator{nullptr, nullptr};
  auto partitions = co_await metadata_->splitManager()->co_listPartitions(
      session, readHandle, evaluator);
  EXPECT_EQ(partitions.size(), kNumBuckets);
}

TEST_F(TestConnectorTest, bucketedTableMultiColumnKeys) {
  constexpr int32_t kNumBuckets = 8;
  constexpr int32_t kNumRows = 64;
  auto schema = ROW({"k1", "k2", "v"}, {BIGINT(), VARCHAR(), DOUBLE()});
  auto table = connector_->addTable(
      "multi_key",
      schema,
      velox::ROW({}),
      TestBucketSpec{{"k1", "k2"}, kNumBuckets});

  auto& layout = *table->primaryLayout();
  EXPECT_NE(layout.partitionType(), nullptr);
  EXPECT_EQ(layout.partitionColumns().size(), 2);

  std::vector<int64_t> k1Values(kNumRows);
  std::iota(k1Values.begin(), k1Values.end(), 0);
  std::vector<std::string> k2Values;
  k2Values.reserve(kNumRows);
  for (int i = 0; i < kNumRows; ++i) {
    k2Values.push_back(fmt::format("s{}", i));
  }
  std::vector<double> vValues(kNumRows, 3.14);

  auto input = makeRowVector(
      {makeFlatVector<int64_t>(k1Values),
       makeFlatVector<std::string>(k2Values),
       makeFlatVector<double>(vValues)});
  connector_->appendData("multi_key", input);

  EXPECT_EQ(table->data().size(), table->dataBucketIds().size());

  const auto expected = referenceBucketIds(input, {0, 1}, kNumBuckets);
  for (size_t i = 0; i < table->data().size(); ++i) {
    const auto firstKey =
        table->data()[i]->childAt(0)->as<SimpleVector<int64_t>>()->valueAt(0);
    EXPECT_EQ(expected[firstKey], table->dataBucketIds()[i]);
  }
}

} // namespace
} // namespace facebook::axiom::connector

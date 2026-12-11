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

#include "axiom/optimizer/tests/HiveQueriesTestBase.h"
#include <gflags/gflags.h>
#include <optional>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/hive/HiveMetadataConfig.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/ConstantExprEvaluator.h"
#include "axiom/optimizer/tests/TpchDataGenerator.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/RegisterParquetWriter.h"

#include <folly/coro/BlockingWait.h>
#include "velox/core/QueryCtx.h"

DEFINE_string(
    tpch_data_path,
    "",
    "If set, TPC-H tests reuse pre-generated sf0.1 Parquet data in this "
    "directory (one subdirectory per table, with .stats files) and skip data "
    "generation. If empty, falls back to the AXIOM_TPCH_DATA_PATH environment "
    "variable (which survives `buck test`, where --flags do not); if that is "
    "also empty, data is generated into a temporary directory on each run.");

namespace facebook::axiom::optimizer::test {

namespace {
// Resolves the reuse directory from --tpch_data_path, else the
// AXIOM_TPCH_DATA_PATH environment variable. std::nullopt means generate.
std::optional<std::string> tpchDataPath() {
  if (!FLAGS_tpch_data_path.empty()) {
    return FLAGS_tpch_data_path;
  }
  if (const char* fromEnv = std::getenv("AXIOM_TPCH_DATA_PATH")) {
    return std::string{fromEnv};
  }
  return std::nullopt;
}
} // namespace

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

const std::string kDefaultSchema{
    connector::hive::LocalHiveConnectorMetadata::kDefaultSchema};

// static
void HiveQueriesTestBase::SetUpTestCase() {
  test::QueryTestBase::SetUpTestCase();

  if (const auto dataPath = tpchDataPath()) {
    localDataPath_ = *dataPath;
  } else {
    gTempDirectory = common::testutil::TempDirectoryPath::create();
    localDataPath_ = gTempDirectory->getPath();
  }
  localFileFormat_ = velox::dwio::common::FileFormat::PARQUET;

  velox::parquet::registerParquetReaderFactory();
  velox::parquet::registerParquetWriterFactory();
}

// static
void HiveQueriesTestBase::TearDownTestCase() {
  velox::parquet::unregisterParquetWriterFactory();
  velox::parquet::unregisterParquetReaderFactory();

  gTempDirectory.reset();
  test::QueryTestBase::TearDownTestCase();
}

void HiveQueriesTestBase::SetUp() {
  test::QueryTestBase::SetUp();
  defaultConnectorId_ = velox::exec::test::kHiveConnectorId;

  setupHiveConnector();

  prestoParser_ = std::make_unique<::axiom::sql::presto::PrestoParser>(
      exec::test::kHiveConnectorId,
      std::string(connector::hive::LocalHiveConnectorMetadata::kDefaultSchema),
      std::make_shared<::axiom::sql::presto::ParserSession>(
          connector::makeTestContext("test"),
          connector::makeTestStatWriter(),
          connector::Properties{},
          ::axiom::sql::presto::ParserOptions{},
          /*vectorIndexCodecTrainer=*/nullptr,
          /*tableFunctions=*/nullptr,
          logical_plan::ExprResolver::makeConstantEvaluator(
              velox::core::QueryCtx::create())));
}

// static
void HiveQueriesTestBase::createTpchTables(
    const std::vector<velox::tpch::Table>& tables) {
  if (tpchDataPath().has_value()) {
    LOG(INFO) << "Reusing TPC-H data from " << localDataPath_
              << "; skipping generation";
    return;
  }
  VELOX_CHECK(gTempDirectory != nullptr, "SetUpTestCase not called");
  TpchDataGenerator::createTables(
      tables, gTempDirectory->getPath(), /*scaleFactor=*/0.1, localFileFormat_);
}

void HiveQueriesTestBase::TearDown() {
  // Its constant evaluator holds a QueryCtx, which must go before the memory
  // manager does.
  prestoParser_.reset();
  hiveMetadata_ = nullptr;
  connector::ConnectorMetadataRegistry::global().erase(
      velox::exec::test::kHiveConnectorId);

  test::QueryTestBase::TearDown();
}

void HiveQueriesTestBase::setupHiveConnector() {
  std::unordered_map<std::string, std::string> configs;
  configs[connector::hive::HiveMetadataConfig::kLocalDataPath] = localDataPath_;
  configs[connector::hive::HiveMetadataConfig::kLocalFileFormat] =
      velox::dwio::common::FileFormatName::toName(localFileFormat_);
  configs.insert(hiveConfig_.begin(), hiveConfig_.end());

  resetHiveConnector(
      std::make_shared<velox::config::ConfigBase>(std::move(configs)));

  auto hiveConnector = dynamic_cast<velox::connector::hive::HiveConnector*>(
      velox::connector::getConnector(velox::exec::test::kHiveConnectorId)
          .get());

  auto metadata = std::make_shared<connector::hive::LocalHiveConnectorMetadata>(
      hiveConnector, velox::memory::memoryManager()->addRootPool());
  hiveMetadata_ = metadata.get();

  connector::ConnectorMetadataRegistry::global().insert(
      velox::exec::test::kHiveConnectorId, std::move(metadata));
}

RowTypePtr HiveQueriesTestBase::getSchema(std::string_view tableName) {
  return hiveMetadata()
      .findTable({kDefaultSchema, std::string(tableName)})
      ->type();
}

// static
runner::test::DistributedPlanBuilder& HiveQueriesTestBase::hiveScan(
    runner::test::DistributedPlanBuilder& builder,
    std::string_view tableName,
    velox::RowTypePtr outputType) {
  return builder.tableScan(
      velox::exec::test::kHiveConnectorId,
      {kDefaultSchema, std::string(tableName)},
      std::move(outputType));
}

// static
runner::test::DistributedPlanBuilder& HiveQueriesTestBase::hiveScan(
    runner::test::DistributedPlanBuilder&& builder,
    std::string_view tableName,
    velox::RowTypePtr outputType) {
  return hiveScan(builder, tableName, std::move(outputType));
}

velox::core::PlanNodePtr HiveQueriesTestBase::toSingleNodePlan(
    std::string_view sql,
    int32_t numDrivers) {
  auto logicalPlan = parseSelect(sql);

  auto plan = planVelox(
                  logicalPlan,
                  {.maxRemotePartitions = 1, .maxLocalPartitions = numDrivers})
                  .plan;

  EXPECT_EQ(1, plan->stages().size());
  return plan->stages().at(0).plan;
}

void HiveQueriesTestBase::checkResults(
    std::string_view sql,
    const MultiFragmentPlan& referencePlan) {
  SCOPED_TRACE(sql);

  auto logicalPlan = parseSelect(sql);
  checkSame(logicalPlan, referencePlan);
}

lp::LogicalPlanNodePtr HiveQueriesTestBase::parseInsert(std::string_view sql) {
  auto statement = prestoParser_->parse(sql);

  VELOX_CHECK(statement->isInsert());
  return statement->as<::axiom::sql::presto::InsertStatement>()->plan();
}

void HiveQueriesTestBase::createEmptyTable(
    const std::string& name,
    const RowTypePtr& tableType,
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  createEmptyTable(
      name, connector::TableDefinition::create(tableType, options));
}

void HiveQueriesTestBase::createEmptyTable(
    const std::string& name,
    connector::TableDefinition definition) {
  hiveMetadata().dropTableIfExists({kDefaultSchema, name});

  auto session = makeSession();
  auto table = folly::coro::blockingWait(
      hiveMetadata().co_createTable(
          session,
          {kDefaultSchema, name},
          std::move(definition),
          /*ifNotExists=*/false,
          /*explain=*/false));
  VELOX_CHECK_NOT_NULL(table);
  auto handle = hiveMetadata().beginWrite(
      session,
      table,
      connector::WriteKind::kCreate,
      /*explain=*/false);
  hiveMetadata().finishWrite(session, handle, {}, nullptr, {}).get();
}

void HiveQueriesTestBase::checkTableData(
    const std::string& tableName,
    const std::vector<RowVectorPtr>& expectedData) {
  auto context = makeContext(exec::test::kHiveConnectorId);
  auto logicalPlan = lp::PlanBuilder(context).tableScan(tableName).build();

  checkSameSingleNode(logicalPlan, expectedData);
}

void HiveQueriesTestBase::createTableFromFiles(
    const std::string& tableName,
    const RowTypePtr& tableType,
    const std::vector<std::string>& filePaths,
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  for (const auto& filePath : filePaths) {
    ASSERT_TRUE(std::filesystem::exists(filePath))
        << "File does not exist: " << filePath;
  }

  auto session = makeSession();
  folly::coro::blockingWait(
      hiveMetadata().co_createTable(
          session,
          {kDefaultSchema, tableName},
          connector::TableDefinition::create(tableType, options),
          /*ifNotExists=*/false,
          /*explain=*/false));

  auto tablePath = localTablePath(tableName);
  for (const auto& filePath : filePaths) {
    auto fileName = std::filesystem::path(filePath).filename().string();
    std::string targetFilePath = fmt::format("{}/{}", tablePath, fileName);
    std::filesystem::copy_file(
        filePath,
        targetFilePath,
        std::filesystem::copy_options::overwrite_existing);
  }

  hiveMetadata().reloadTableFromPath({kDefaultSchema, tableName});
}

std::string HiveQueriesTestBase::localTablePath(std::string_view tableName) {
  return fmt::format("{}/{}", localDataPath_, tableName);
}

void HiveQueriesTestBase::runCreateTable(const std::string& sql) {
  auto statement = prestoParser_->parse(sql);
  VELOX_CHECK(statement->isCreateTable());
  const auto* create =
      statement->as<::axiom::sql::presto::CreateTableStatement>();
  createEmptyTable(
      create->tableName().table,
      create->definition(ConstantExprEvaluator::evaluateProperties));
}

void HiveQueriesTestBase::runCtas(const std::string& sql) {
  auto statement = prestoParser_->parse(sql);
  VELOX_CHECK(statement->isCreateTableAsSelect());

  auto ctasStatement =
      statement->as<::axiom::sql::presto::CreateTableAsSelectStatement>();

  hiveMetadata().dropTableIfExists(ctasStatement->tableName());

  auto session = makeSession();
  auto table = folly::coro::blockingWait(
      hiveMetadata().co_createTable(
          session,
          ctasStatement->tableName(),
          ctasStatement->definition(ConstantExprEvaluator::evaluateProperties),
          /*ifNotExists=*/false,
          /*explain=*/false));
  VELOX_CHECK_NOT_NULL(table);

  connector::SchemaResolver schemaResolver{
      connector::ConnectorMetadataRegistry::global()};
  schemaResolver.setTargetTable(
      ctasStatement->connectorId(), ctasStatement->tableName(), table);

  auto plan = planVelox(ctasStatement->plan(), schemaResolver);
  runFragmentedPlan(plan);
}

} // namespace facebook::axiom::optimizer::test

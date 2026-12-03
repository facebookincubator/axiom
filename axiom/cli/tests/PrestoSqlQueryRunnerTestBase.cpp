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

#include "axiom/cli/tests/PrestoSqlQueryRunnerTestBase.h"

#include "velox/dwio/common/Options.h"

using namespace facebook::velox;

namespace axiom::sql {

const std::string PrestoSqlQueryRunnerTestBase::kDefaultSchema{
    facebook::axiom::connector::TestConnector::kDefaultSchema};

void PrestoSqlQueryRunnerTestBase::SetUpTestCase() {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
}

void PrestoSqlQueryRunnerTestBase::SetUp() {
  runner_ = makeRunner();
}

PrestoSqlQueryRunnerTestHandle<> PrestoSqlQueryRunnerTestBase::makeRunner(
    const std::string& connectorId,
    std::function<std::string()> queryIdGenerator,
    PermissionCheck permissionCheck,
    LogicalPlanCheck logicalPlanCheck) {
  return makeRunner(
      [&](facebook::axiom::Connectors& connectors) {
        testConnector_ = std::dynamic_pointer_cast<
            facebook::axiom::connector::TestConnector>(
            connectors.registerTestConnector(connectorId));
        VELOX_CHECK_NOT_NULL(testConnector_);

        return std::make_pair(testConnector_->connectorId(), kDefaultSchema);
      },
      std::move(queryIdGenerator),
      std::move(permissionCheck),
      std::move(logicalPlanCheck));
}

PrestoSqlQueryRunnerTestHandle<> PrestoSqlQueryRunnerTestBase::makeRunner(
    const std::function<std::pair<std::string, std::string>(
        facebook::axiom::Connectors&)>& initializeConnectors,
    std::function<std::string()> queryIdGenerator,
    PermissionCheck permissionCheck,
    LogicalPlanCheck logicalPlanCheck) {
  PrestoSqlQueryRunnerTestHandle runner{
      "test_user", vectorIndexCodecTrainer_, &progressScheduler_, useV2_};
  auto& connectors = runner.connectors();

  runner->initialize(
      [&]() { return initializeConnectors(connectors); },
      std::move(permissionCheck),
      std::move(logicalPlanCheck),
      std::move(queryIdGenerator));

  return runner;
}

PrestoSqlQueryRunnerTestHandle<>
PrestoSqlQueryRunnerTestBase::makeLocalHiveRunner(const std::string& dataPath) {
  return makeRunner([&](facebook::axiom::Connectors& connectors) {
    connectors.registerLocalHiveConnector(
        dataPath,
        std::string(
            dwio::common::FileFormatName::toName(
                dwio::common::FileFormat::DWRF)),
        "hive");
    return std::make_pair(std::string("hive"), std::string("default"));
  });
}

PrestoSqlQueryRunner::SqlResult PrestoSqlQueryRunnerTestBase::run(
    std::string_view sql) {
  return runner_->run(sql, {});
}

RowVectorPtr PrestoSqlQueryRunnerTestBase::fetchSingleRow(
    std::string_view sql,
    const PrestoSqlQueryRunner::RunOptions& options) {
  auto result = runner_->run(sql, options);
  VELOX_CHECK(!result.message.has_value(), "Query failed: {}", *result.message);
  VELOX_CHECK_EQ(1, result.results.size());
  VELOX_CHECK_EQ(1, result.results[0]->size());
  return result.results[0];
}

} // namespace axiom::sql

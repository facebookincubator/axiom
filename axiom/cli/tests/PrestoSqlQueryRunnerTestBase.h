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
#pragma once

#include <folly/executors/FunctionScheduler.h>
#include <gtest/gtest.h>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "axiom/cli/Connectors.h"
#include "axiom/cli/PrestoSqlQueryRunner.h"
#include "axiom/cli/tests/PrestoSqlQueryRunnerTestHandle.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace axiom::sql {

// Shared fixture for tests that drive queries through a PrestoSqlQueryRunner.
// It backs the runner with a TestConnector by default; a derived fixture can
// pass its own connectors to makeRunner().
class PrestoSqlQueryRunnerTestBase
    : public ::testing::Test,
      public facebook::velox::test::VectorTestBase {
 protected:
  // Installs the process-wide Velox MemoryManager the runner allocates from.
  static void SetUpTestCase();

  // Builds runner_.
  void SetUp() override;

  // Builds a PrestoSqlQueryRunner over a freshly created TestConnector
  // registered under 'connectorId', wired as the default connector/schema.
  PrestoSqlQueryRunnerTestHandle<> makeRunner(
      const std::string& connectorId = "test",
      std::function<std::string()> queryIdGenerator = {},
      PermissionCheck permissionCheck = {},
      LogicalPlanCheck logicalPlanCheck = {});

  // Builds a PrestoSqlQueryRunner over the catalogs 'initializeConnectors'
  // registers; it returns the connector id and schema to use by default.
  PrestoSqlQueryRunnerTestHandle<> makeRunner(
      const std::function<std::pair<std::string, std::string>(
          facebook::axiom::Connectors&)>& initializeConnectors,
      std::function<std::string()> queryIdGenerator = {},
      PermissionCheck permissionCheck = {},
      LogicalPlanCheck logicalPlanCheck = {});

  // Builds a PrestoSqlQueryRunner over a local Hive connector 'hive' that
  // stores DWRF files under 'dataPath', wired as the default connector with
  // schema 'default'.
  PrestoSqlQueryRunnerTestHandle<> makeLocalHiveRunner(
      const std::string& dataPath);

  // Runs 'sql' on runner_ with default options.
  PrestoSqlQueryRunner::SqlResult run(std::string_view sql);

  // Runs 'sql', which must succeed and return exactly one row, and returns it.
  facebook::velox::RowVectorPtr fetchSingleRow(
      std::string_view sql,
      const PrestoSqlQueryRunner::RunOptions& options = {});

  // Runs 'sql', which must return a single row and a single column, and returns
  // that value.
  template <typename T>
  T fetchSingleValue(
      std::string_view sql,
      const PrestoSqlQueryRunner::RunOptions& options = {}) {
    return fetchSingleRow(sql, options)->childAt(0)->variantAt(0).value<T>();
  }

  // Runs 'sql', which must return a single row and a single BIGINT column, and
  // returns that value.
  int64_t fetchSingleInt64(
      std::string_view sql,
      const PrestoSqlQueryRunner::RunOptions& options = {}) {
    return fetchSingleValue<int64_t>(sql, options);
  }

  // Default schema of the TestConnectors makeRunner() creates.
  static const std::string kDefaultSchema;

  // Drives progress polling for runners built by makeRunner(); declared before
  // runner_ so it outlives any reporter a query starts.
  folly::FunctionScheduler progressScheduler_;

  PrestoSqlQueryRunnerTestHandle<> runner_;
  std::shared_ptr<facebook::axiom::connector::TestConnector> testConnector_;

  // The codec trainer of the runners makeRunner() builds, or null.
  std::shared_ptr<const presto::VectorIndexCodecTrainer>
      vectorIndexCodecTrainer_;
};

} // namespace axiom::sql

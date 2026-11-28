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

#include "axiom/pyspark/runners/LocalRunner.h"

#include <folly/coro/BlockingWait.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include "axiom/pyspark/runners/Runner.h"
#include "axiom/runner/LocalRunner.h"
#include "velox/common/base/Exceptions.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/ExchangeSource.h"
#include "velox/exec/python/PythonEnvironmentResolver.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"
#include "velox/serializers/CompactRowSerializer.h"
#include "velox/serializers/PrestoSerializer.h"

DEFINE_int32(num_workers, 4, "Number of in-process workers");
DEFINE_int32(num_drivers, 4, "Number of drivers per worker");

using namespace ::facebook;

namespace axiom::collagen::runner {
namespace {

folly::CPUThreadPoolExecutor* getCPUExecutor() {
  static auto executor = std::make_shared<folly::CPUThreadPoolExecutor>(
      FLAGS_num_workers * FLAGS_num_drivers);
  return executor.get();
}

/// A runner implementation that executes plans using Velox LocalRunner.
class LocalRunner : public Runner {
 public:
  LocalRunner(
      const std::string& runId,
      ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      ::facebook::axiom::optimizer::FinishWrite finishWrite,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)
      : Runner(
            runId,
            std::move(plan),
            std::move(finishWrite),
            std::move(pool)) {
    aggregatePool_ = rootPool_->addAggregateChild("TestRunner");
    VELOX_CHECK_NOT_NULL(aggregatePool_, "Failed to create aggregate pool");

    leafPool_ = aggregatePool_->addLeafChild("LocalRunner");
    VELOX_CHECK_NOT_NULL(leafPool_, "Failed to create leaf pool");
  }

  ~LocalRunner() override = default;

  std::vector<::facebook::velox::RowVectorPtr> execute(
      const std::unordered_map<std::string, std::string>& queryConfigs = {})
      override;

 private:
  std::shared_ptr<::facebook::velox::memory::MemoryPool> aggregatePool_;
  std::shared_ptr<::facebook::velox::memory::MemoryPool> leafPool_;
};

std::vector<velox::RowVectorPtr> LocalRunner::execute(
    const std::unordered_map<std::string, std::string>& queryConfigs) {
  std::vector<velox::RowVectorPtr> results;

  auto queryCtx = velox::core::QueryCtx::create(
      getCPUExecutor(),
      velox::core::QueryConfig{queryConfigs},
      {}, // Connector configs
      velox::cache::AsyncDataCache::getInstance(),
      aggregatePool_);
  // Python UDFs run in an environment the server names by a file:// URI.
  auto pythonResolvers =
      std::make_shared<velox::exec::python::PythonEnvironmentResolvers>();
  pythonResolvers->insert(
      "file", std::make_shared<velox::exec::python::FileEnvironmentResolver>());
  queryCtx->setRegistry(
      velox::exec::python::PythonEnvironmentResolvers::kRegistryKey,
      std::move(pythonResolvers));

  auto splitSourceFactory =
      std::make_shared<facebook::axiom::runner::ConnectorSplitSourceFactory>();

  auto runner = std::make_shared<facebook::axiom::runner::LocalRunner>(
      std::make_shared<facebook::axiom::runner::RunnerSession>(
          std::make_shared<facebook::axiom::connector::ConnectorContext>(
              queryCtx->queryId(),
              /*user=*/"pyspark-runner",
              facebook::axiom::connector::ConnectorProperties{},
              facebook::axiom::connector::ConnectorContext::
                  noopStatWriterProvider(),
              facebook::axiom::connector::ConnectorMetadataRegistry::global()),
          std::make_shared<velox::NoopRuntimeStatWriter>(),
          facebook::axiom::runner::Properties{}),
      plan_,
      std::move(finishWrite_),
      queryCtx,
      splitSourceFactory,
      leafPool_,
      /*baseSpillDirectory=*/"");
  runner->drain(
      [&](velox::RowVectorPtr batch) { results.push_back(std::move(batch)); });
  return results;
}

} // namespace

void registerLocalRunnerFactory(const std::string& runnerId) {
  // The workers of a plan run in this process and exchange data in it, in
  // either format the optimizer picks for an exchange.
  velox::exec::ExchangeSource::registerFactory(
      velox::exec::test::createLocalExchangeSource);
  velox::serializer::presto::PrestoVectorSerde::tryRegisterNamedVectorSerde();
  velox::serializer::CompactRowVectorSerde::tryRegisterNamedVectorSerde();

  registerRunnerFactory(
      runnerId,
      [](const std::string& runId,
         ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
         ::facebook::axiom::optimizer::FinishWrite finishWrite,
         std::shared_ptr<::facebook::velox::memory::MemoryPool> pool) {
        return std::make_unique<LocalRunner>(
            runId, std::move(plan), std::move(finishWrite), std::move(pool));
      },
      {
          .maxRemotePartitions = FLAGS_num_workers,
          .maxLocalPartitions = FLAGS_num_drivers,
      });
}

} // namespace axiom::collagen::runner

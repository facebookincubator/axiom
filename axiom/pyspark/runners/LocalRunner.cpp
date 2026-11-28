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

#include "axiom/application/SessionProperties.h"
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
      std::string queryId,
      const std::unordered_map<std::string, std::string>& veloxProperties,
      ::facebook::axiom::connector::ConnectorProperties connectorProperties,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)
      : Runner(
            std::move(queryId),
            std::move(connectorProperties),
            std::move(pool)),
        aggregatePool_{rootPool_->addAggregateChild(queryId_)},
        leafPool_{aggregatePool_->addLeafChild("LocalRunner")},
        queryCtx_{makeQueryCtx(veloxProperties)} {}

  const std::shared_ptr<velox::core::QueryCtx>& queryCtx() const override {
    return queryCtx_;
  }

  void execute(
      ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      ::facebook::axiom::optimizer::FinishWrite finishWrite,
      const std::function<void(::facebook::velox::RowVectorPtr)>& onBatch)
      override;

 private:
  // Returns a QueryCtx with 'veloxProperties', the connector properties, and
  // the resolvers of Python environments.
  std::shared_ptr<velox::core::QueryCtx> makeQueryCtx(
      const std::unordered_map<std::string, std::string>& veloxProperties)
      const;

  const std::shared_ptr<::facebook::velox::memory::MemoryPool> aggregatePool_;
  const std::shared_ptr<::facebook::velox::memory::MemoryPool> leafPool_;
  const std::shared_ptr<velox::core::QueryCtx> queryCtx_;
};

std::shared_ptr<velox::core::QueryCtx> LocalRunner::makeQueryCtx(
    const std::unordered_map<std::string, std::string>& veloxProperties) const {
  auto queryCtx =
      velox::core::QueryCtx::Builder()
          .executor(getCPUExecutor())
          .queryConfig(velox::core::QueryConfig{veloxProperties})
          .connectorConfigs(
              facebook::axiom::application::SessionProperties::connectorConfigs(
                  connectorProperties_))
          .pool(aggregatePool_)
          .queryId(queryId_)
          .build();
  // Python UDFs run in an environment the server names by a file:// URI.
  auto pythonResolvers =
      std::make_shared<velox::exec::python::PythonEnvironmentResolvers>();
  pythonResolvers->insert(
      "file", std::make_shared<velox::exec::python::FileEnvironmentResolver>());
  queryCtx->setRegistry(
      velox::exec::python::PythonEnvironmentResolvers::kRegistryKey,
      std::move(pythonResolvers));
  return queryCtx;
}

void LocalRunner::execute(
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite,
    const std::function<void(velox::RowVectorPtr)>& onBatch) {
  auto runner = std::make_shared<facebook::axiom::runner::LocalRunner>(
      std::make_shared<facebook::axiom::runner::RunnerSession>(
          std::make_shared<facebook::axiom::connector::ConnectorContext>(
              queryId_,
              /*user=*/"pyspark-runner",
              connectorProperties_,
              facebook::axiom::connector::ConnectorContext::
                  noopStatWriterProvider(),
              facebook::axiom::connector::ConnectorMetadataRegistry::global()),
          std::make_shared<velox::NoopRuntimeStatWriter>(),
          facebook::axiom::runner::Properties{}),
      std::move(plan),
      std::move(finishWrite),
      queryCtx_,
      std::make_shared<facebook::axiom::runner::ConnectorSplitSourceFactory>(),
      leafPool_,
      /*baseSpillDirectory=*/"");
  runner->drain(onBatch);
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
      [](const std::string& queryId,
         const std::unordered_map<std::string, std::string>& veloxProperties,
         ::facebook::axiom::connector::ConnectorProperties connectorProperties,
         std::shared_ptr<::facebook::velox::memory::MemoryPool> pool) {
        return std::make_unique<LocalRunner>(
            queryId,
            veloxProperties,
            std::move(connectorProperties),
            std::move(pool));
      },
      {
          .maxRemotePartitions = FLAGS_num_workers,
          .maxLocalPartitions = FLAGS_num_drivers,
      });
}

} // namespace axiom::collagen::runner

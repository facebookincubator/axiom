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

using namespace ::facebook;

namespace axiom::collagen::runner {
namespace {

/// A runner implementation that executes plans using Velox LocalRunner.
class LocalRunner : public Runner {
 public:
  LocalRunner(
      ::facebook::axiom::connector::ConnectorContextPtr connectorContext,
      const std::unordered_map<std::string, std::string>& veloxProperties,
      ::facebook::axiom::connector::ConnectorProperties connectorProperties,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool,
      std::shared_ptr<folly::Executor> executor)
      : Runner(
            std::move(connectorContext),
            std::move(connectorProperties),
            std::move(pool)),
        aggregatePool_{
            rootPool_->addAggregateChild(connectorContext_->queryId())},
        leafPool_{aggregatePool_->addLeafChild("LocalRunner")},
        executor_{std::move(executor)},
        queryCtx_{makeQueryCtx(veloxProperties)} {}

  const std::shared_ptr<velox::core::QueryCtx>& queryCtx() const override {
    return queryCtx_;
  }

  facebook::axiom::runner::Runner::ObservedValues execute(
      ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      ::facebook::axiom::optimizer::FinishWrite finishWrite,
      const std::function<void(::facebook::velox::RowVectorPtr)>& onBatch)
      override;

  std::string analyze(
      ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      ::facebook::axiom::optimizer::FinishWrite finishWrite,
      const ::facebook::axiom::optimizer::NodePredictionMap& estimates,
      bool verbose) override;

 private:
  // Returns an axiom runner for 'plan' that runs on 'queryCtx_'.
  std::shared_ptr<facebook::axiom::runner::LocalRunner> makeRunner(
      ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      ::facebook::axiom::optimizer::FinishWrite finishWrite) const;

  // Returns a QueryCtx that runs on 'executor_', with 'veloxProperties', the
  // connector properties, and the resolvers of Python environments.
  std::shared_ptr<velox::core::QueryCtx> makeQueryCtx(
      const std::unordered_map<std::string, std::string>& veloxProperties)
      const;

  const std::shared_ptr<::facebook::velox::memory::MemoryPool> aggregatePool_;
  const std::shared_ptr<::facebook::velox::memory::MemoryPool> leafPool_;
  // Runs the query's drivers. Declared before 'queryCtx_', which holds it as
  // a raw pointer, so that it outlives the QueryCtx.
  const std::shared_ptr<folly::Executor> executor_;
  const std::shared_ptr<velox::core::QueryCtx> queryCtx_;
};

std::shared_ptr<velox::core::QueryCtx> LocalRunner::makeQueryCtx(
    const std::unordered_map<std::string, std::string>& veloxProperties) const {
  auto queryCtx =
      velox::core::QueryCtx::Builder()
          .executor(executor_.get())
          .queryConfig(velox::core::QueryConfig{veloxProperties})
          .connectorConfigs(
              facebook::axiom::application::SessionProperties::connectorConfigs(
                  connectorProperties_))
          .pool(aggregatePool_)
          .queryId(connectorContext_->queryId())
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

std::shared_ptr<facebook::axiom::runner::LocalRunner> LocalRunner::makeRunner(
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite) const {
  return std::make_shared<facebook::axiom::runner::LocalRunner>(
      std::make_shared<facebook::axiom::runner::RunnerSession>(
          connectorContext_,
          std::make_shared<velox::NoopRuntimeStatWriter>(),
          facebook::axiom::runner::Properties{}),
      std::move(plan),
      std::move(finishWrite),
      queryCtx_,
      std::make_shared<facebook::axiom::runner::ConnectorSplitSourceFactory>(),
      leafPool_,
      /*baseSpillDirectory=*/"");
}

facebook::axiom::runner::Runner::ObservedValues LocalRunner::execute(
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite,
    const std::function<void(velox::RowVectorPtr)>& onBatch) {
  const auto runner = makeRunner(std::move(plan), std::move(finishWrite));
  runner->drain(onBatch);
  return runner->observedValues();
}

std::string LocalRunner::analyze(
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite,
    const ::facebook::axiom::optimizer::NodePredictionMap& estimates,
    bool verbose) {
  const auto runner = makeRunner(std::move(plan), std::move(finishWrite));
  runner->drain([](const velox::RowVectorPtr& /*batch*/) {});
  return runner->printPlanWithStats(
      verbose,
      [&](const velox::core::PlanNodeId& nodeId,
          std::string_view indentation,
          std::ostream& out) {
        auto it = estimates.find(nodeId);
        if (it != estimates.end()) {
          out << indentation << "Estimate: " << it->second.toString()
              << std::endl;
        }
      });
}

} // namespace

RunnerFactory makeLocalRunnerFactory(int numWorkers, int numDrivers) {
  // The workers of a plan run in this process and exchange data in it, in
  // either format the optimizer picks for an exchange.
  velox::exec::ExchangeSource::registerFactory(
      velox::exec::test::createLocalExchangeSource);
  velox::serializer::presto::PrestoVectorSerde::tryRegisterNamedVectorSerde();
  velox::serializer::CompactRowVectorSerde::tryRegisterNamedVectorSerde();

  // Shared by the runners of all queries; each runner holds a reference.
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor =
      std::make_shared<folly::CPUThreadPoolExecutor>(numWorkers * numDrivers);
  return {
      .makeRunner =
          [executor](
              ::facebook::axiom::connector::ConnectorContextPtr
                  connectorContext,
              const std::unordered_map<std::string, std::string>&
                  veloxProperties,
              ::facebook::axiom::connector::ConnectorProperties
                  connectorProperties,
              std::shared_ptr<::facebook::velox::memory::MemoryPool> pool) {
            return std::make_unique<LocalRunner>(
                std::move(connectorContext),
                veloxProperties,
                std::move(connectorProperties),
                std::move(pool),
                executor);
          },
      .planOptions =
          {
              .maxRemotePartitions = numWorkers,
              .maxLocalPartitions = numDrivers,
          },
  };
}

} // namespace axiom::collagen::runner

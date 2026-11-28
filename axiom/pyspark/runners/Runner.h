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

#include <functional>

#include "axiom/connectors/ConnectorSession.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "velox/core/QueryCtx.h"
#include "velox/vector/ComplexVector.h"

namespace axiom::collagen::runner {

/// Runs one query. Created before the query is planned, so that planning and
/// execution share its QueryCtx:
///
///   auto runner = buildRunner(
///       runnerId, queryId, veloxProperties, connectorProperties, pool);
///   auto plan = optimize(..., runner->queryCtx(), ...);
///   runner->execute(plan.plan, plan.finishWrite, onBatch);
class Runner {
 public:
  /// 'queryId' identifies the query, 'connectorProperties' are each
  /// connector's session properties, and 'pool' is the root pool for its
  /// memory.
  Runner(
      std::string queryId,
      facebook::axiom::connector::ConnectorProperties connectorProperties,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool);

  virtual ~Runner() = default;

  /// Returns the query's QueryCtx.
  virtual const std::shared_ptr<::facebook::velox::core::QueryCtx>& queryCtx()
      const = 0;

  /// Runs 'plan' and calls 'onBatch' with each result batch as it is produced,
  /// one batch at a time, on the calling thread. An exception from 'onBatch'
  /// stops the run and is rethrown.
  virtual void execute(
      facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      facebook::axiom::optimizer::FinishWrite finishWrite,
      const std::function<void(::facebook::velox::RowVectorPtr)>& onBatch) = 0;

 protected:
  // Identifies the query.
  const std::string queryId_;

  // Each connector's session properties.
  const facebook::axiom::connector::ConnectorProperties connectorProperties_;

  // The root pool for the query's memory.
  const std::shared_ptr<::facebook::velox::memory::MemoryPool> rootPool_;
};

using TRunnerFactory = std::function<std::unique_ptr<Runner>(
    const std::string& queryId,
    const std::unordered_map<std::string, std::string>& veloxProperties,
    facebook::axiom::connector::ConnectorProperties connectorProperties,
    std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)>;

/// Registers a factory for a given runnerId, with the options plans for its
/// runners are made with, such as how many workers and threads a plan uses.
void registerRunnerFactory(
    const std::string& runnerId,
    TRunnerFactory factory,
    const facebook::axiom::optimizer::MultiFragmentPlan::Options& planOptions);

/// Returns the plan options registered with the factory for 'runnerId'.
const facebook::axiom::optimizer::MultiFragmentPlan::Options& planOptions(
    const std::string& runnerId);

/// Builds a runner for query 'queryId', with Velox query properties
/// 'veloxProperties', using the factory registered for 'runnerId'.
std::unique_ptr<Runner> buildRunner(
    const std::string& runnerId,
    const std::string& queryId,
    const std::unordered_map<std::string, std::string>& veloxProperties,
    facebook::axiom::connector::ConnectorProperties connectorProperties,
    std::shared_ptr<::facebook::velox::memory::MemoryPool> pool);

} // namespace axiom::collagen::runner

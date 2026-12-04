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

#include "axiom/connectors/ConnectorContext.h"
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/NodePrediction.h"
#include "axiom/runner/Runner.h"
#include "velox/core/QueryCtx.h"
#include "velox/vector/ComplexVector.h"

namespace axiom::collagen::runner {

/// Runs one query. Created before the query is planned, so that planning and
/// execution share its QueryCtx:
///
///   auto runner = factory.makeRunner(
///       connectorContext, veloxProperties, connectorProperties, pool);
///   auto plan = optimize(..., runner->queryCtx(), ...);
///   runner->execute(plan.plan, plan.finishWrite, onBatch);
class Runner {
 public:
  /// 'connectorContext' is the query's connector context, shared with its
  /// planning, 'connectorProperties' are each connector's session properties,
  /// and 'pool' is the root pool for its memory.
  Runner(
      facebook::axiom::connector::ConnectorContextPtr connectorContext,
      facebook::axiom::connector::ConnectorProperties connectorProperties,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool);

  virtual ~Runner() = default;

  /// Returns the query's QueryCtx.
  virtual const std::shared_ptr<::facebook::velox::core::QueryCtx>& queryCtx()
      const = 0;

  /// Runs 'plan' and calls 'onBatch' with each result batch as it is produced,
  /// one batch at a time, on the calling thread. An exception from 'onBatch'
  /// stops the run and is rethrown. Returns the plan's observed values.
  virtual facebook::axiom::runner::Runner::ObservedValues execute(
      facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      facebook::axiom::optimizer::FinishWrite finishWrite,
      const std::function<void(::facebook::velox::RowVectorPtr)>& onBatch) = 0;

  /// Runs 'plan', discarding its rows, and returns the plan with the runtime
  /// statistics of each operator and, from 'estimates', the optimizer's
  /// estimate of each node. 'verbose' adds the counters particular to each
  /// operator.
  virtual std::string analyze(
      facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
      facebook::axiom::optimizer::FinishWrite finishWrite,
      const facebook::axiom::optimizer::NodePredictionMap& estimates,
      bool verbose) = 0;

 protected:
  // The query's connector context: its id, user and connector sessions.
  const facebook::axiom::connector::ConnectorContextPtr connectorContext_;

  // Each connector's session properties.
  const facebook::axiom::connector::ConnectorProperties connectorProperties_;

  // The root pool for the query's memory.
  const std::shared_ptr<::facebook::velox::memory::MemoryPool> rootPool_;
};

/// Makes the runners of a server's queries.
struct RunnerFactory {
  /// Makes the runner of the query 'connectorContext' belongs to, with Velox
  /// query properties 'veloxProperties'.
  std::function<std::unique_ptr<Runner>(
      facebook::axiom::connector::ConnectorContextPtr connectorContext,
      const std::unordered_map<std::string, std::string>& veloxProperties,
      facebook::axiom::connector::ConnectorProperties connectorProperties,
      std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)>
      makeRunner;

  /// The options plans for these runners are made with, such as how many
  /// workers and threads a plan uses.
  facebook::axiom::optimizer::MultiFragmentPlan::Options planOptions;
};

} // namespace axiom::collagen::runner

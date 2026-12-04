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

#include "axiom/optimizer/PhysicalPlanAndEmit.h"

#include "axiom/optimizer/PlanPhysicalPass.h"

namespace facebook::axiom::optimizer {

EmitPass::Result physicalPlanAndEmit(
    NodeCP root,
    const ColumnVector& outputColumns,
    const std::vector<std::string>& outputNames,
    Builder& builder,
    const OptimizerSession& session,
    velox::core::ExpressionEvaluator& evaluator,
    const MultiFragmentPlan::Options& options) {
  EstimateProvider estimateProvider;
  NodeCP physicalPlanned = PlanPhysicalPass::run(
      root,
      builder,
      evaluator,
      estimateProvider,
      session,
      session.options(),
      options.maxRemotePartitions,
      options.maxLocalPartitions);
  return EmitPass::run(
      physicalPlanned,
      outputColumns,
      outputNames,
      session,
      evaluator,
      estimateProvider,
      options,
      /*observes=*/{});
}

} // namespace facebook::axiom::optimizer

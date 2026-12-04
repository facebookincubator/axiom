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

#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanNode.h"

namespace facebook::axiom::optimizer {

/// Lowers a tree-IR into the fragments of a `MultiFragmentPlan`.
class EmitPass {
 public:
  /// Output of `run`.
  struct Result {
    /// The plan's stages, root stage last; empty when the connector carries
    /// out a write itself.
    std::vector<velox::core::Stage> stages;
    /// What the scans of each stage need, for the stages that need anything.
    folly::F14FastMap<int32_t, FragmentScans> scans;
    /// Set when the plan writes a table; empty otherwise.
    FinishWrite finishWrite;
    /// Per-node estimates, keyed by emitted `PlanNodeId`, for EXPLAIN. Empty
    /// when estimates are unavailable.
    NodePredictionMap prediction;
    /// The observations of the plan, one per Observe in 'observes'.
    std::vector<Observation> observations;
  };

  /// Lowers the tree-IR rooted at 'root' into fragments, projecting to the
  /// user-visible layout described by 'outputColumns' and 'outputNames'
  /// (aligned 1:1). A global `ir.Exchange` becomes a fragment boundary (a
  /// producer fragment ending in `PartitionedOutput`, a consumer `Exchange`);
  /// a driver-scoped exchange becomes a `LocalPartition`. For
  /// `options.maxRemotePartitions > 1` a final gather collects the distributed
  /// output into a single root fragment; for `maxRemotePartitions == 1` the
  /// result is one fragment. 'session' supplies the connector session for
  /// table writes. A `Scan` carries the connector handle it is read with.
  /// 'estimateProvider' supplies the per-node predictions. 'observes' are
  /// the plan's Observe nodes as translated, also those no longer in the plan.
  /// Throws VELOX_NYI for unsupported node or expression types.
  static Result run(
      NodeCP root,
      const ColumnVector& outputColumns,
      const std::vector<std::string>& outputNames,
      const OptimizerSession& session,
      velox::core::ExpressionEvaluator& evaluator,
      EstimateProvider& estimateProvider,
      const MultiFragmentPlan::Options& options,
      const std::vector<const Observe*>& observes);
};

} // namespace facebook::axiom::optimizer

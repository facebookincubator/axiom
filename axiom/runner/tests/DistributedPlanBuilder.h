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

#include "axiom/common/SchemaTableName.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

namespace facebook::axiom::runner::test {

class AxiomTableScanResolver;

/// Builder for distributed plans. Adds a shuffle() and related
/// methods for building PartitionedOutput-Exchange pairs between
/// fragments. Not thread safe.
class DistributedPlanBuilder : public velox::exec::test::PlanBuilder {
 public:
  /// Constructs a top level DistributedPlanBuilder.
  DistributedPlanBuilder(
      const optimizer::MultiFragmentPlan::Options& options,
      std::shared_ptr<velox::core::PlanNodeIdGenerator> planNodeIdGenerator,
      velox::memory::MemoryPool* pool = nullptr);

  /// Constructs a child builder. Used for branching plans, e.g. the subplan for
  /// a join build side.
  DistributedPlanBuilder(DistributedPlanBuilder& root);

  ~DistributedPlanBuilder() override;

  /// Returns a builder for a leaf subplan of this builder's plan, e.g. a join
  /// build side that reads no shuffle: its planNode() becomes an input of this
  /// builder's plan. It shares this builder's plan node ids and table scans, so
  /// build() on this builder records the leaf's scans. The leaf's own fragment
  /// is never built: stages a shuffle on the leaf would add are left out of the
  /// plan.
  ///
  ///   auto build = builder.leaf();
  ///   build.tableScan(connectorId, buildTable, buildType);
  ///   builder.tableScan(connectorId, probeTable, probeType)
  ///       .hashJoin({"a"}, {"b"}, build.planNode(), "", {"a", "b"});
  DistributedPlanBuilder leaf();

  /// Adds a scan of the columns of 'outputType' of 'table' in connector
  /// 'connectorId', built from the Axiom table handle the connector creates.
  /// build() records a scan record for the scan. Hides PlanBuilder's tableScan
  /// overloads, which build Velox handles only.
  DistributedPlanBuilder& tableScan(
      std::string connectorId,
      SchemaTableName table,
      velox::RowTypePtr outputType);

  DistributedPlanBuilder& shufflePartitioned(
      const std::vector<std::string>& keys,
      int numPartitions,
      bool replicateNullsAndAny,
      const std::vector<std::string>& outputLayout = {}) override;

  velox::core::PlanNodePtr shufflePartitionedResult(
      const std::vector<std::string>& keys,
      int numPartitions,
      bool replicateNullsAndAny,
      const std::vector<std::string>& outputLayout = {}) override;

  velox::core::PlanNodePtr shuffleBroadcastResult() override;

  /// Returns the planned stages. The builder will be empty after this. This
  /// is only called on the root builder.
  std::vector<velox::core::Stage> stages();

  optimizer::MultiFragmentPlanPtr build();

 private:
  // Constructs a top level builder whose table scans go through 'resolver'.
  DistributedPlanBuilder(
      const optimizer::MultiFragmentPlan::Options& options,
      std::shared_ptr<velox::core::PlanNodeIdGenerator> planNodeIdGenerator,
      velox::memory::MemoryPool* pool,
      std::shared_ptr<AxiomTableScanResolver> resolver);

  void newFragment(std::optional<int32_t> numRemotePartitions = std::nullopt);

  void appendFragments(std::vector<velox::core::Stage> fragments);

  void addExchange(
      const velox::RowTypePtr& producerType,
      int32_t producerStageId,
      velox::core::Stage& fragment);

  const optimizer::MultiFragmentPlan::Options options_;

  DistributedPlanBuilder* const root_;

  // Stack of outstanding builders. The last element is the immediately
  // enclosing one. When returning an ExchangeNode from returnShuffle, the stack
  // is used to establish the linkage between the fragment of the returning
  // builder and the fragment current in the calling builder. Only filled in the
  // root builder.
  std::vector<DistributedPlanBuilder*> stack_;

  // Builds the table scans of this builder, its children and its leaves from
  // Axiom table handles, and records them. Shared by all of them, so build()
  // finds the records of every scan in the plan.
  std::shared_ptr<AxiomTableScanResolver> resolver_;

  // Fragment counter. Only used in root builder.
  int32_t fragmentCounter_{0};

  // The fragment being built. Will be moved to the root builder's 'fragments_'
  // when complete.
  std::unique_ptr<velox::core::Stage> current_;

  // The fragments gathered under this builder. Moved to the root builder when
  // returning the subplan.
  std::vector<velox::core::Stage> fragments_;
};

} // namespace facebook::axiom::runner::test

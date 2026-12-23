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
#include <optional>
#include <variant>

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include "axiom/common/Enums.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "velox/core/MultiStagePlan.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::axiom::optimizer {

/// Identifies which field of ColumnStatistics an aggregate populates.
enum class ColumnStatField {
  kCount,
  kCountIf,
  kMin,
  kMax,
  kApproxDistinct,
  kSumDataSize,
  kVectorCount,
};

AXIOM_DECLARE_ENUM_NAME(ColumnStatField);

/// Maps stats aggregates for one table column to the ColumnStatistics fields
/// they populate.
struct ColumnStatMapping {
  /// Name of the column in the table schema.
  std::string columnName;

  /// Ordered list of stat fields collected for this column. Each field
  /// corresponds to one consecutive stats channel in the Velox write output.
  std::vector<ColumnStatField> fields;
};

/// Describes how to extract column statistics from Velox write results.
/// Built by the optimizer alongside ColumnStatsSpec and stored on FinishWrite.
struct WriteStatsMapping {
  /// Per-column stat mappings. The aggregate channels appear in this order
  /// in the stats output, after any grouping key columns.
  std::vector<ColumnStatMapping> columns;

  /// Number of grouping key columns in the stats aggregation. These appear
  /// as the first stats columns (after row_count, fragment, context). Zero
  /// when there are no grouping keys.
  uint32_t numGroupingKeys{0};

  /// Table-level names for the grouping key columns, in the same order as
  /// they appear in the stats output. The stats output may use write-input
  /// column names (e.g. "expr_0"), but the grouping keys RowVector passed to
  /// finishWrite must use table column names (e.g. "pk"). Empty when there
  /// are no grouping keys.
  std::vector<std::string> groupingKeyNames;
};

/// Callbacks to finalize writing to a connector after the query completes.
/// The runner calls 'commit' once the query succeeds, or 'abort' if it fails
/// before that. A failed commit aborts the write itself.
class FinishWrite {
 public:
  FinishWrite() = default;
  FinishWrite(const FinishWrite&) = delete;
  FinishWrite(FinishWrite&& other) noexcept;
  FinishWrite& operator=(const FinishWrite&) = delete;
  FinishWrite& operator=(FinishWrite&& other) noexcept;

  FinishWrite(
      std::shared_ptr<connector::ConnectorMetadata> metadata,
      std::string connectorId,
      connector::ConnectorSessionPtr session,
      connector::ConnectorWriteHandlePtr handle,
      WriteStatsMapping statsMapping = {});

  /// Commits a DELETE through finishDelete and aborts it through abortDelete.
  FinishWrite(
      std::shared_ptr<connector::ConnectorMetadata> metadata,
      std::string connectorId,
      connector::ConnectorSessionPtr session,
      connector::ConnectorDeleteHandlePtr handle);

  /// Best-effort abort if not already committed or aborted.
  ~FinishWrite();

  explicit operator bool() const {
    return operation_.has_value();
  }

  /// Commits a CREATE or INSERT through finishWrite, or a DELETE through
  /// finishDelete. Returns the number of rows written or removed. On any
  /// failure, including a failed finish call, aborts the write before
  /// failing. Do not call abort() afterwards.
  [[nodiscard]] connector::RowsFuture commit(
      const std::vector<velox::RowVectorPtr>& writeResults) &&;

  /// Aborts the write. Must be called if commit is not called.
  [[nodiscard]] velox::ContinueFuture abort() && noexcept;

  /// Returns a description of the write for EXPLAIN, naming the connector and
  /// leaving the detail to the handle. Empty if there is no write.
  std::string toString() const;

 private:
  struct WriteOperation {
    connector::ConnectorWriteHandlePtr handle;
    WriteStatsMapping statsMapping;
  };

  struct DeleteOperation {
    connector::ConnectorDeleteHandlePtr handle;
  };

  using Operation = std::variant<WriteOperation, DeleteOperation>;

  // Calls finishDelete, or finishWrite with the stats split out of
  // 'writeResults'.
  connector::RowsFuture finish(
      const std::vector<velox::RowVectorPtr>& writeResults) const;

  // Aborts the write or the DELETE that 'operation' holds.
  static velox::ContinueFuture abortOperation(
      connector::ConnectorMetadata& metadata,
      const connector::ConnectorSessionPtr& session,
      const Operation& operation) noexcept;

  std::shared_ptr<connector::ConnectorMetadata> metadata_;
  std::string connectorId_;
  connector::ConnectorSessionPtr session_;
  std::optional<Operation> operation_;
};

/// Describes one scan of a stage of a MultiFragmentPlan: the read handle a
/// runner makes the scan's split source from, the partitioning its splits are
/// routed by, and its sampling.
struct FragmentScan {
  /// The read handle for the scan. The runner supplies the handle to the
  /// connector's split manager; the Velox scan node itself carries only the
  /// Velox handle the read handle wraps. Handles stay in process: they are
  /// never serialized with the plan. Always set: every record describes a
  /// table scan.
  connector::ConnectorReadHandlePtr readHandle;

  /// The partitioning a grouped scan is read by, already coarsened to
  /// the worker count, passed to ConnectorSplitManager::getSplitSource;
  /// the connector tags each emitted Split with a remotePartition the
  /// runtime routes by. All grouped scans of a stage share
  /// numPartitions(), which is the stage's numRemotePartitions. Null
  /// when the scan is not grouped.
  std::shared_ptr<connector::PartitionType> groupedPartitionType;

  /// The TABLESAMPLE SYSTEM percentage for the scan. The split source
  /// emits each split with this probability, in the open interval
  /// (0, 100). Empty when the scan is not sampled.
  std::optional<double> samplePercentage;
};

/// The scans of one stage of a MultiFragmentPlan. A runner makes split sources
/// from these records, for the scans
/// MultiFragmentPlan::listScansInDependencyOrder() lists:
///
///   plan.listScansInDependencyOrder(
///       stage.id,
///       [&](const velox::core::PlanNodeId& scanId, const FragmentScan& scan) {
///         auto source = splitManager->getSplitSource(
///             session,
///             scan.readHandle,
///             partitions,
///             scan.groupedPartitionType,
///             scan.samplePercentage);
///         ... // Schedules the splits of 'source' to the scan 'scanId'.
///       });
///
/// The scans of a stage are its TableScanNodes, including the lookup source of
/// an index lookup join and the scans of a fixed point's initial plans. A fixed
/// point's body reads only the loop's state, so the TableScanNodes in it are
/// not scans of the stage. The MultiFragmentPlan constructor checks that:
///   - Every scan of the stage has a record whose readHandle wraps the scan
///     node's Velox handle, and every record names a scan of the stage.
///   - The grouped scans share numPartitions(), which is the stage's
///     numRemotePartitions.
struct FragmentScans {
  /// A record for every scan of the stage, by scan node id.
  folly::F14FastMap<velox::core::PlanNodeId, FragmentScan> scans;

  /// Returns the number of grouped scans. A stage with any routes their
  /// splits to its tasks by remotePartition.
  size_t numGroupedScans() const;

  /// Returns the ids of the grouped scans.
  folly::F14FastSet<velox::core::PlanNodeId> groupedScanIds() const;
};

/// An observation that a Velox ObserveNode in a plan computes: how to merge
/// the partial rows its operators hand to Task's onObserved callback into the
/// observed values. The runner collects the rows of all drivers and tasks and
/// runs the plan mergePlan() makes over them:
///
///   auto plan = observation.mergePlan(std::move(partials));
///   // One row: the observed values, in the order of 'valueNames'.
struct Observation {
  /// Id of the ObserveNode. Empty when the optimizer removed the observation
  /// because the plan above it produces no rows; the values are then over no
  /// rows.
  velox::core::PlanNodeId planNodeId;
  /// The observation's name.
  std::string name;
  /// Names of the aggregates, which 'values' read their results by. The
  /// partial rows carry each aggregate's state under the same name.
  std::vector<std::string> aggregateNames;
  /// Final aggregates, one per aggregate, each over its partial state.
  std::vector<velox::core::AggregationNode::Aggregate> finalAggregates;
  /// Names of the observed values.
  std::vector<std::string> valueNames;
  /// Expressions that compute the observed values from the aggregates'
  /// results, which they read by 'aggregateNames'. A value that is an
  /// aggregate's result is a reference to that aggregate's name.
  std::vector<velox::core::TypedExprPtr> values;

  /// Returns the type of the partial rows: each aggregate's state, under the
  /// aggregate's name.
  velox::RowTypePtr partialType() const;

  /// Returns a plan that merges 'partials' into one row of the observed
  /// values: a final aggregation of the partial rows, then 'values' over its
  /// results. 'partials' must not be empty; an observation over no rows has
  /// one empty vector of partialType().
  velox::core::PlanNodePtr mergePlan(
      std::vector<velox::RowVectorPtr> partials) const;
};

/// Describes a distributed plan handed to a Runner for parallel/distributed
/// execution: a velox::core::MultiStagePlan, what Axiom adds about reading the
/// scans of its stages, and the options the plan was made for. A write the
/// connector performs through metadata alone runs no stage, so its plan is
/// empty.
///
///   MultiFragmentPlan plan(std::move(stages), std::move(scans), options);
///   for (const auto& stage : plan.stages()) {
///     const auto& scans = plan.scansOf(stage.id);
///     ...
///   }
///   plan.stagePlan().root();  // produces the query result
class MultiFragmentPlan {
 public:
  /// Describes options for running a MultiFragmentPlan.
  struct Options {
    /// Query id used as a prefix for tasks ids.
    std::string queryId;

    /// Maximum number of remote partitions for one stage of execution. If 1,
    /// there are no exchanges.
    /// The optimizer may lower it, so a plan carries the count it was planned
    /// for rather than the count available.
    int32_t maxRemotePartitions{1};

    /// Maximum number of local partitions, i.e. threads in a stage in a
    /// worker. If 1, there are no local exchanges.
    int32_t maxLocalPartitions{4};

    /// Controls how query results are delivered from the root stage.
    ///
    /// When true, wraps the root of the root stage in a PartitionedOutputNode
    /// that serializes results for remote consumption via exchange. With
    /// multiple workers, results remain distributed across worker nodes — no
    /// gather is added, so the caller must read from each worker
    /// independently. Even with a single worker, the PartitionedOutputNode is
    /// added to enable remote consumption.
    ///
    /// When false (default), results are consumed locally from the root
    /// stage. With multiple workers, the planner adds a gather stage to
    /// collect results onto a single node. With a single worker, no
    /// additional nodes are added.
    bool remoteOutput{false};

    /// The shuffle options of every exchange between stages. When unset, an
    /// exchange
    /// uses the in-memory transport and a serde chosen from its row type. The
    /// output that carries query results to the client (see 'remoteOutput')
    /// uses the in-memory transport and the Presto serde either way.
    std::optional<velox::core::ShuffleOptions> shuffleOptions;

    /// The id of the plan's first node. The plan numbers its nodes from it.
    int32_t firstPlanNodeId{0};

    /// Returns options for single-node, single-threaded local execution.
    /// Used by constant folding, which runs its plan serially in the caller's
    /// thread regardless of the query's distributed options.
    static Options singleNode() {
      return Options{
          .maxRemotePartitions = 1,
          .maxLocalPartitions = 1,
          .remoteOutput = false};
    }
  };

  /// Makes a plan of 'stages', which form a velox::core::MultiStagePlan unless
  /// empty; the constructor throws a user error if they do not. 'scans' maps a
  /// stage id to the scans of the stage, which must hold what FragmentScans
  /// lists; the constructor checks it.
  MultiFragmentPlan(
      std::vector<velox::core::Stage> stages,
      folly::F14FastMap<int32_t, FragmentScans> scans,
      Options options,
      std::vector<Observation> observations = {});

  /// Returns true for a plan that runs no stage.
  bool empty() const {
    return !stagePlan_.has_value();
  }

  /// Returns the stages. Requires !empty().
  const velox::core::MultiStagePlan& stagePlan() const;

  /// Returns the stages in the order they were given; empty when empty().
  const std::vector<velox::core::Stage>& stages() const;

  /// Returns the scans of stage 'stageId'; empty for a stage
  /// without scans.
  const FragmentScans& scansOf(int32_t stageId) const;

  /// Calls 'visit' with the id and record of each scan of stage 'stageId' that
  /// takes splits, in data dependency order: a scan comes before the scans
  /// whose operators wait for its input.
  ///   - Hash, nested loop, spatial and vector search joins: the build side
  ///     before the probe side.
  ///   - Index lookup joins: the lookup source before the probe side. The
  ///     lookup source takes splits only if its handle needs index splits.
  ///   - Fixed points: the scans of the initial plans, in the order the
  ///     plans are declared.
  ///   - Other nodes: the scans under each source, in source order.
  /// Walks the stage's plan on each call. 'scanId' and 'scan' refer into this
  /// plan and stay valid as long as it does.
  void listScansInDependencyOrder(
      int32_t stageId,
      const std::function<void(
          const velox::core::PlanNodeId& scanId,
          const FragmentScan& scan)>& visit) const;

  const Options& options() const {
    return options_;
  }

  /// Returns the observations of the plan's ObserveNodes.
  const std::vector<Observation>& observations() const {
    return observations_;
  }

  /// Returns the largest id of this plan's nodes, or firstPlanNodeId - 1 for
  /// a plan without stages.
  int32_t maxPlanNodeId() const;

  /// @param detailed If true, includes details of each plan node. Otherwise,
  /// only node types are included.
  /// @param addContext Optional lambda to add context to plan nodes. Receives
  /// plan node ID, indentation and std::ostream where to append the context.
  /// Start each line of context with 'indentation' and end with a new-line
  /// character.
  std::string toString(
      bool detailed = true,
      const std::function<void(
          const velox::core::PlanNodeId& nodeId,
          std::string_view indentation,
          std::ostream& out)>& addContext = nullptr) const;

  /// Prints the summary of the plan using PlanNode::toSummaryString() API.
  std::string toSummaryString(
      velox::core::PlanSummaryOptions options = {}) const;

 private:
  const std::optional<velox::core::MultiStagePlan> stagePlan_;
  const folly::F14FastMap<int32_t, FragmentScans> scans_;
  const Options options_;
  const std::vector<Observation> observations_;
};

using MultiFragmentPlanPtr = std::shared_ptr<const MultiFragmentPlan>;

} // namespace facebook::axiom::optimizer

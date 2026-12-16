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

#include <folly/coro/AsyncScope.h>

#include "axiom/connectors/ConnectorSplitManager.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/runner/Runner.h"
#include "axiom/runner/RunnerSession.h"
#include "velox/common/base/SpillConfig.h"
#include "velox/connectors/Connector.h"
#include "velox/exec/Cursor.h"
#include "velox/exec/fixedpoint/FixedPointVerdicts.h"

namespace folly {
class CPUThreadPoolExecutor;
}

namespace facebook::axiom::runner {

/// A factory for getting a SplitSource for each TableScan. The splits produced
/// may depend on partition keys, buckets etc mentioned by each tableScan.
class SplitSourceFactory {
 public:
  virtual ~SplitSourceFactory() = default;

  /// Returns a splitSource for the scan 'scanId' with record 'scan' across
  /// all Tasks of the fragment. The source will be invoked to produce splits
  /// for each individual worker running the scan. When the record's
  /// groupedPartitionType is non-null, emitted Splits are tagged with a
  /// remotePartition. When its samplePercentage is set (TABLESAMPLE SYSTEM),
  /// the source emits each split with that probability. The source is made
  /// from the record's readHandle.
  virtual std::shared_ptr<connector::SplitSource> splitSourceForScan(
      const RunnerSessionPtr& session,
      const velox::core::PlanNodeId& scanId,
      const optimizer::FragmentScan& scan,
      velox::core::ExpressionEvaluator& evaluator) = 0;
};

class SimpleSplitSourceFactory : public SplitSourceFactory {
 public:
  explicit SimpleSplitSourceFactory(
      folly::F14FastMap<
          velox::core::PlanNodeId,
          std::vector<std::shared_ptr<velox::connector::ConnectorSplit>>>
          nodeSplitMap)
      : nodeSplitMap_(std::move(nodeSplitMap)) {}

  std::shared_ptr<connector::SplitSource> splitSourceForScan(
      const RunnerSessionPtr& session,
      const velox::core::PlanNodeId& scanId,
      const optimizer::FragmentScan& scan,
      velox::core::ExpressionEvaluator& evaluator) override;

 private:
  folly::F14FastMap<
      velox::core::PlanNodeId,
      std::vector<std::shared_ptr<velox::connector::ConnectorSplit>>>
      nodeSplitMap_;
};

/// Generic SplitSourceFactory that delegates the work to ConnectorSplitManager.
/// Split enumeration is the runner's work, so its metrics land in the runner's
/// bucket of the store 'session' carries, not the scanned connector's.
class ConnectorSplitSourceFactory : public SplitSourceFactory {
 public:
  std::shared_ptr<connector::SplitSource> splitSourceForScan(
      const RunnerSessionPtr& session,
      const velox::core::PlanNodeId& scanId,
      const optimizer::FragmentScan& scan,
      velox::core::ExpressionEvaluator& evaluator) override;
};

/// Runner for in-process execution of a distributed plan.
class LocalRunner : public Runner,
                    public std::enable_shared_from_this<LocalRunner> {
 public:
  /// One sample per scan node, covering the connector call that enumerates the
  /// partitions to read. Precedes execution rather than nesting in it.
  static constexpr std::string_view kListPartitionsWallNanos{
      "listPartitionsWallNanos"};

  /// Sum is the total number of partitions listed; count is the number of scan
  /// nodes that listed any.
  static constexpr std::string_view kListPartitionsCount{"listPartitionsCount"};

  /// Covers pulling splits out of a split source. Overlaps the execute phase
  /// timing, since enumeration runs alongside the tasks it feeds.
  static constexpr std::string_view kGetSplitsWallNanos{"getSplitsWallNanos"};

  /// Sum is the total number of splits produced; count follows
  /// kGetSplitsWallNanos.
  static constexpr std::string_view kGetSplitsCount{"getSplitsCount"};

  /// @param outputPool Optional memory pool to use for allocating memory for
  /// query results. Required if 'finishWrite' is set.
  /// @param baseSpillDirectory Base directory for spill files. If non-empty,
  /// each task gets a unique subdirectory under this path. Empty disables
  /// spilling at the task level.
  LocalRunner(
      RunnerSessionPtr session,
      optimizer::MultiFragmentPlanPtr plan,
      optimizer::FinishWrite finishWrite,
      std::shared_ptr<velox::core::QueryCtx> queryCtx,
      std::shared_ptr<SplitSourceFactory> splitSourceFactory,
      std::shared_ptr<velox::memory::MemoryPool> outputPool,
      std::string baseSpillDirectory);

  ~LocalRunner() override;

  LocalRunner(LocalRunner&&) = delete;
  LocalRunner& operator=(LocalRunner&&) = delete;

  /// Returns a list of fragments from the 'plan' specified in constructor
  /// sorted in topological order.
  ///
  /// Note: Topological sort is a linear ordering of nodes in a directed acyclic
  /// graph (DAG), where for every directed edge from node A to node B, A
  /// appears before B in the sequence. It's essentially a way to arrange tasks
  /// or items with dependencies so that all prerequisites are completed before
  /// the dependent tasks.
  const std::vector<velox::core::Stage>& stages() const override {
    return fragments_;
  }

  /// Returns aggregated runtime stats for each stage in 'stages()'.
  /// Corresponds 1:1 to 'stages()'. For multi-task fragments, stats from all
  /// tasks are aggregated together. While running this is a live snapshot; once
  /// execution has been reaped and the final stats captured, it returns those.
  std::vector<velox::exec::TaskStats> stats() const override;

  /// Prints the distributed plan annotated with runtime stats. Similar to
  /// velox::exec::printPlanWithStats and velox::exec::Task::printPlanWithStats
  /// APIs.
  /// @param includeCustomStats If true, prints operator-specific counters.
  /// @param addContext Optional lambda to add context to plan nodes. Receives
  /// plan node ID, indentation and std::ostream where to append the context.
  /// Start each line of context with 'indentation' and end with a new-line
  /// character.
  std::string printPlanWithStats(
      bool includeCustomStats = false,
      const std::function<void(
          const velox::core::PlanNodeId& nodeId,
          std::string_view indentation,
          std::ostream& out)>& addContext = nullptr) const;

  State state() const override {
    return state_;
  }

  ObservedValues observedValues() const override;

 protected:
  // Cancels local tasks and reaps split generation, final stats, and pools.
  folly::coro::Task<void> co_cleanupImpl() override;

 private:
  // Produces the local result stream under Runner's stable cancellation token.
  folly::coro::AsyncGenerator<velox::RowVectorPtr> executeImpl() override;

  // Fixed timeout for co_reap()'s task waits (stop running, then release
  // resources).
  static constexpr int32_t kReapTimeoutMicros = 1'000'000;

  // Best-effort attempt to cancel the execution. May be invoked from any
  // thread (via the cancellation callback), without serialization, and is
  // idempotent. A no-op once execution has finished (state() == kFinished).
  // Otherwise state() becomes kCancelled (without fabricating an error_) and
  // the in-flight or next pull surfaces cooperative cancellation.
  void cancelTasks();

  // Awaited reap shared by result generator cleanup and the co_runWrite() error
  // path. Joins the split scope, then waits for all tasks to complete in two
  // phases (stop running, then release resources), each bounded by
  // kReapTimeoutMicros.
  // Captures a final stats snapshot once every task has stopped running, so a
  // subsequent stats() returns final stats rather than the in-progress
  // snapshot. Idempotent (re-entry is a no-op once the scope is joined and
  // stages_ cleared) and safe when state() == kInitialized (execute() created
  // but never pulled): in that case it just joins the empty split scope.
  folly::coro::Task<void> co_reap();

  // Cancelable single-batch pull; starts execution on the first call. Returns
  // nullptr at end of output.
  folly::coro::Task<velox::RowVectorPtr> co_pull();

  // Reads all results and calls commit(...) on them if successful. Catches
  // exceptions, reaps and rethrows on error. Returns the number of rows
  // written. Drives the cancelable pull, so it honors the awaiting scope's
  // cancellation during the produce/drain phase (the commit itself is a
  // point of no return and runs to completion).
  [[nodiscard]] folly::coro::Task<std::optional<int64_t>> co_runWrite();

  // Builds a single-row vector with 'rows' in a "rows" BIGINT column.
  velox::RowVectorPtr makeWriteResult(std::optional<int64_t> rows);

  // Creates coordinator hooks when any fragment contains a fixed point.
  // True when a fragment holds a FixedPointNode.
  // Returns the fixed-point hooks for the 'numWorkers' tasks of one stage,
  // which run 'plan' and whose worker d has the task id 'workerTaskId(d)', or
  // null when 'plan' holds no fixed point. The runner keeps them for its
  // lifetime.
  const velox::exec::FixedPointOptions* makeFixedPointOptions(
      int32_t numWorkers,
      std::function<std::string(int32_t worker)> workerTaskId,
      const velox::core::PlanNodePtr& plan);

  // Returns the tasks' onObserved callback, which keeps copies of the partial
  // rows in observedPartials_.
  velox::exec::Task::ObservedCallback observedCallback();

  void start();

  void makeStages(const std::shared_ptr<velox::exec::Task>& lastStageTask);

  std::shared_ptr<connector::SplitSource> splitSourceForScan(
      const RunnerSessionPtr& session,
      const velox::core::PlanNodeId& scanId,
      const optimizer::FragmentScan& scan);

  // Aggregates the live per-fragment task stats. This is the in-progress
  // snapshot returned by stats() before the run completes. Caller must hold
  // mutex_.
  std::vector<velox::exec::TaskStats> aggregatedStats() const;

  // Serializes 'cursor_', 'error_', and mutation of 'stages_' (which
  // cancelTasks()/reap() read from a task thread while makeStages() is still
  // building it).
  mutable std::mutex mutex_;

  const RunnerSessionPtr session_;
  const optimizer::MultiFragmentPlanPtr plan_;
  const std::vector<velox::core::Stage> fragments_;
  optimizer::FinishWrite finishWrite_;

  // Runs a fixed point's orchestration separately from the executor used by
  // its iteration tasks. Created only for a plan containing a fixed point.
  std::unique_ptr<folly::CPUThreadPoolExecutor> fixedPointExecutor_;
  // Carries each loop's verdict from worker 0 to its peers.
  const std::shared_ptr<velox::exec::FixedPointVerdicts> fixedPointVerdicts_{
      std::make_shared<velox::exec::FixedPointVerdicts>()};
  // Keeps the tasks' fixed-point hooks, one per stage, valid for the runner's
  // lifetime.
  std::vector<std::unique_ptr<velox::exec::FixedPointOptions>>
      fixedPointOptions_;
  velox::exec::CursorParameters params_;
  std::shared_ptr<velox::memory::MemoryPool> splitExpressionPool_;
  std::unique_ptr<velox::core::ExpressionEvaluator> splitExpressionEvaluator_;

  std::atomic<State> state_{State::kInitialized};

  std::unique_ptr<velox::exec::TaskCursor> cursor_;
  std::vector<std::vector<std::shared_ptr<velox::exec::Task>>> stages_;
  // Final stats captured by co_reap() once all tasks stopped running.
  // Once set, stats() returns this instead of the live snapshot, which lets
  // stats() report final stats after the tasks have been torn down.
  std::optional<std::vector<velox::exec::TaskStats>> finalStats_;
  std::exception_ptr error_;
  // The partial rows the plan's ObserveNodes handed over, by node id. Copies
  // in params_.outputPool.
  folly::Synchronized<folly::F14FastMap<
      velox::core::PlanNodeId,
      std::vector<velox::RowVectorPtr>>>
      observedPartials_;
  std::shared_ptr<SplitSourceFactory> splitSourceFactory_;
  // Base directory for task spill files. Empty disables spilling.
  std::string baseSpillDirectory_;
  // Cancellable so teardown can stop split enumeration promptly rather than
  // draining each source to noMoreSplits. co_reap() cancelAndJoinAsync()s it.
  folly::coro::CancellableAsyncScope splitScope_{/*throwOnJoin=*/true};
  bool splitScopeJoined_{false};
  // Set once result generator cleanup has reaped. The destructor asserts that
  // cleanup completed or that execution never started.
  bool closed_{false};
};

} // namespace facebook::axiom::runner

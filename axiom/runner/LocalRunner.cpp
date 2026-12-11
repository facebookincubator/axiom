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

#include "axiom/runner/LocalRunner.h"
#include <folly/CancellationToken.h>
#include <folly/OperationCancelled.h>
#include <folly/container/F14Map.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/AsyncScope.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Coroutine.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <stack>
#include "axiom/connectors/ConnectorMetadata.h"
#include "velox/common/base/SpillConfig.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/time/Timer.h"
#include "velox/core/FixedPointPlanNodes.h"
#include "velox/exec/Exchange.h"
#include "velox/exec/ExchangeWiring.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/fixedpoint/FixedPointOptions.h"
#include "velox/exec/fixedpoint/FixedPointSplit.h"
#include "velox/exec/fixedpoint/FixedPointVerdicts.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"
#include "velox/expression/Expr.h"

namespace facebook::axiom::runner {
namespace {

/// Testing proxy for a split source managed by a system with full metadata
/// access.
class SimpleSplitSource : public connector::SplitSource {
 public:
  explicit SimpleSplitSource(
      std::vector<std::shared_ptr<velox::connector::ConnectorSplit>> splits)
      : splits_(std::move(splits)) {}

  folly::coro::Task<connector::SplitBatch> co_getSplits(
      uint32_t maxSplitCount) override {
    connector::SplitBatch batch;
    auto end = std::min(
        nextIndex_ + static_cast<size_t>(maxSplitCount), splits_.size());
    for (auto i = nextIndex_; i < end; ++i) {
      batch.splits.push_back(
          connector::Split{.connectorSplit = std::move(splits_.at(i))});
    }
    nextIndex_ = end;
    batch.noMoreSplits = (nextIndex_ >= splits_.size());
    co_return batch;
  }

 private:
  std::vector<std::shared_ptr<velox::connector::ConnectorSplit>> splits_;
  size_t nextIndex_{0};
};
} // namespace

std::shared_ptr<connector::SplitSource>
SimpleSplitSourceFactory::splitSourceForScan(
    const RunnerSessionPtr& /* session */,
    const velox::core::TableScanNode& scan,
    velox::core::ExpressionEvaluator& /*evaluator*/,
    const std::shared_ptr<connector::PartitionType>& /*partitionType*/,
    std::optional<double> samplePercentage) {
  VELOX_USER_CHECK(
      !samplePercentage.has_value(),
      "SYSTEM sampling is not supported for pre-materialized splits");
  auto it = nodeSplitMap_.find(scan.id());
  if (it == nodeSplitMap_.end()) {
    VELOX_FAIL("Splits are not provided for scan {}", scan.id());
  }
  return std::make_shared<SimpleSplitSource>(it->second);
}

std::shared_ptr<connector::SplitSource>
ConnectorSplitSourceFactory::splitSourceForScan(
    const RunnerSessionPtr& session,
    const velox::core::TableScanNode& scan,
    velox::core::ExpressionEvaluator& evaluator,
    const std::shared_ptr<connector::PartitionType>& partitionType,
    std::optional<double> samplePercentage) {
  VELOX_CHECK_NOT_NULL(session);

  const auto& handle = scan.tableHandle();
  auto metadata = session->connectorMetadata(handle->connectorId());
  auto splitManager = metadata->splitManager();
  auto connectorSession = session->context()->sessionFor(handle->connectorId());

  auto listStart = std::chrono::steady_clock::now();
  auto partitions = folly::coro::blockingWait(
      splitManager->co_listPartitions(connectorSession, handle, evaluator));
  auto& runnerWriter = session->statsWriter();
  runnerWriter.addTiming(
      LocalRunner::kListPartitionsWallNanos,
      std::chrono::steady_clock::now() - listStart);
  runnerWriter.addCount(LocalRunner::kListPartitionsCount, partitions.size());

  return splitManager->getSplitSource(
      connectorSession, handle, partitions, partitionType, samplePercentage);
}

namespace {

std::shared_ptr<velox::exec::RemoteConnectorSplit> remoteSplit(
    const std::string& taskId) {
  return std::make_shared<velox::exec::RemoteConnectorSplit>(taskId);
}

// Builds per-task SpillDiskOptions under the base spill directory. Each task
// gets a unique subdirectory created lazily on first spill.
std::optional<velox::common::SpillDiskOptions> makeSpillDiskOptions(
    const std::string& baseSpillDirectory,
    const std::string& taskId) {
  if (baseSpillDirectory.empty()) {
    return std::nullopt;
  }
  velox::common::SpillDiskOptions options;
  options.spillDirPath = fmt::format("{}/{}", baseSpillDirectory, taskId);
  options.spillDirCreated = false;
  options.spillDirCreateCb = [path = options.spillDirPath]() {
    auto fileSystem = velox::filesystems::getFileSystem(path, nullptr);
    fileSystem->mkdir(path);
    return path;
  };
  return options;
}

folly::coro::Task<void> co_generateAndDistributeSplits(
    std::shared_ptr<connector::SplitSource> source,
    velox::core::PlanNodeId scanId,
    std::vector<std::shared_ptr<velox::exec::Task>> tasks,
    bool grouped,
    std::function<void(std::exception_ptr)> onError,
    velox::BaseRuntimeStatWriter& runnerWriter) {
  std::exception_ptr ex;
  // Injected by CancellableAsyncScope::add(); the runner's co_reap() requests
  // cancellation on teardown so this loop stops enumerating instead of draining
  // the source to noMoreSplits.
  const auto cancelToken = co_await folly::coro::co_current_cancellation_token;
  try {
    VELOX_CHECK(!tasks.empty(), "tasks must not be empty");

    auto getSplitsStart = std::chrono::steady_clock::now();
    int64_t splitCount = 0;
    size_t taskIdx = 0;
    for (;;) {
      // Teardown requested: the tasks are being reaped, so remaining splits are
      // unnecessary. Bounds the reap's split-scope join to one co_getSplits().
      if (cancelToken.isCancellationRequested()) {
        break;
      }
      auto batch = co_await source->co_getSplits(1);
      for (auto& split : batch.splits) {
        size_t targetTask;
        if (grouped) {
          // Grouped execution routes each split to the task owning its
          // remote partition. The connector tags grouped splits with a
          // remotePartition in [0, tasks.size()); same-partition splits must
          // share a task.
          VELOX_CHECK(
              split.remotePartition.has_value(),
              "Grouped scan produced a split without a remotePartition: {}",
              scanId);
          VELOX_CHECK_LT(
              static_cast<size_t>(*split.remotePartition), tasks.size());
          targetTask = static_cast<size_t>(*split.remotePartition);
        } else {
          // Not grouped: round-robin. Any remotePartition a connector stamped
          // is ignored here rather than used as a task index that could be out
          // of range.
          targetTask = taskIdx;
          taskIdx = (taskIdx + 1) % tasks.size();
        }
        tasks.at(targetTask)
            ->addSplit(
                scanId, velox::exec::Split(std::move(split.connectorSplit)));
        ++splitCount;
      }
      if (batch.noMoreSplits) {
        break;
      }
    }
    for (auto& task : tasks) {
      task->noMoreSplits(scanId);
    }

    runnerWriter.addTiming(
        LocalRunner::kGetSplitsWallNanos,
        std::chrono::steady_clock::now() - getSplitsStart);
    runnerWriter.addCount(LocalRunner::kGetSplitsCount, splitCount);
  } catch (const folly::OperationCancelled&) {
    // co_getSplits() observed the teardown cancellation mid-call. This is a
    // clean stop, not a query error, so do not propagate it to onError().
  } catch (...) {
    ex = std::current_exception();
  }
  co_await source->co_close();
  if (ex) {
    onError(ex);
    std::rethrow_exception(ex);
  }
}

void getTopologicalOrder(
    const std::vector<velox::core::Stage>& fragments,
    int32_t index,
    const folly::F14FastMap<int32_t, int32_t>& fragmentIdToIndex,
    std::vector<bool>& visited,
    std::stack<int32_t>& indices) {
  visited[index] = true;
  for (const auto& input : fragments.at(index).inputs) {
    if (!visited[fragmentIdToIndex.at(input.producerStageId)]) {
      getTopologicalOrder(
          fragments,
          fragmentIdToIndex.at(input.producerStageId),
          fragmentIdToIndex,
          visited,
          indices);
    }
  }
  indices.push(index);
}

std::vector<velox::core::Stage> topologicalSort(
    const std::vector<velox::core::Stage>& fragments) {
  folly::F14FastMap<int32_t, int32_t> fragmentIdToIndex;
  for (auto i = 0; i < fragments.size(); ++i) {
    fragmentIdToIndex[fragments[i].id] = i;
  }

  std::stack<int32_t> indices;
  std::vector<bool> visited(fragments.size(), false);
  for (auto i = 0; i < fragments.size(); ++i) {
    if (!visited[i]) {
      getTopologicalOrder(fragments, i, fragmentIdToIndex, visited, indices);
    }
  }

  VELOX_CHECK_EQ(indices.size(), fragments.size());
  std::vector<velox::core::Stage> result;
  result.reserve(indices.size());
  while (!indices.empty()) {
    result.push_back(fragments[indices.top()]);
    indices.pop();
  }
  std::reverse(result.begin(), result.end());
  return result;
}
} // namespace

LocalRunner::LocalRunner(
    RunnerSessionPtr session,
    optimizer::MultiFragmentPlanPtr plan,
    optimizer::FinishWrite finishWrite,
    std::shared_ptr<velox::core::QueryCtx> queryCtx,
    std::shared_ptr<SplitSourceFactory> splitSourceFactory,
    std::shared_ptr<velox::memory::MemoryPool> outputPool,
    std::string baseSpillDirectory)
    : session_{std::move(session)},
      plan_{std::move(plan)},
      fragments_{topologicalSort(plan_->stages())},
      finishWrite_{std::move(finishWrite)},
      splitSourceFactory_{std::move(splitSourceFactory)},
      baseSpillDirectory_{std::move(baseSpillDirectory)} {
  params_.queryCtx = std::move(queryCtx);
  params_.outputPool = std::move(outputPool);
  if (params_.outputPool == nullptr) {
    // Own the cursor's output pool (held by params_ for the runner's lifetime)
    // rather than letting the cursor create an internal one. Result batches are
    // allocated here, and reap() releases the cursor while a caller may still
    // hold batches; a runner-owned pool lets those batches outlive the cursor.
    // It is freed when the runner is destroyed.
    params_.outputPool =
        params_.queryCtx->pool()->addLeafChild("localRunnerOutput");
  }
  splitExpressionPool_ =
      params_.queryCtx->pool()->addLeafChild("splitExpressionEvaluation");
  splitExpressionEvaluator_ =
      std::make_unique<velox::exec::SimpleExpressionEvaluator>(
          params_.queryCtx.get(), splitExpressionPool_.get());
  if (!baseSpillDirectory_.empty()) {
    params_.spillDirectory = baseSpillDirectory_;
  }

  VELOX_CHECK_NOT_NULL(session_);
  VELOX_CHECK_NOT_NULL(splitSourceFactory_);
  VELOX_CHECK(!finishWrite_ || params_.outputPool != nullptr);
  if (!fragments_.empty()) {
    VELOX_CHECK_LE(
        fragments_.back().numRemotePartitions.value_or(1),
        1,
        "Last fragment must be single-task");
  }
}

LocalRunner::~LocalRunner() {
  // A started runner must be wound down by awaiting its result generator's
  // cleanup before destruction. The destructor asserts that cleanup completed.
  // The generator returned by execute() still requires cleanup when it was
  // never pulled.
  VELOX_CHECK(
      closed_ || state_ == State::kInitialized,
      "Result generator cleanup must be awaited before destroying a started "
      "LocalRunner");
  // CancellableAsyncScope requires cancelAndJoinAsync()/joinAsync() to complete
  // before it is destroyed. Generator cleanup already did so for a started
  // runner; for a never-started one the scope is empty and this returns
  // immediately.
  if (!splitScopeJoined_) {
    folly::coro::blockingWait(splitScope_.cancelAndJoinAsync());
  }
}

folly::coro::Task<velox::RowVectorPtr> LocalRunner::co_pull() {
  if (!cursor_) {
    start();
  }

  // start() can return without a cursor if the run was cancelled or errored
  // before starting. There is no cursor to surface the reason, so do it here: a
  // genuine error as itself, a pure cancel as cooperative cancellation. Once a
  // cursor exists, moveNext() itself surfaces a cancelled task as
  // folly::OperationCancelled (translated in TaskCursor) and a genuine error as
  // itself.
  if (!cursor_) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (error_) {
        std::rethrow_exception(error_);
      }
    }
    throw folly::OperationCancelled{};
  }

  velox::ContinueFuture future = velox::ContinueFuture::makeEmpty();
  // The parallel TaskQueue wakes the consumer only when a batch is queued or
  // all producers are finished/drained, so a resolved wait-future implies the
  // next dequeue yields data-or-terminal -- a single await is enough. The
  // serial cursor (Task::next) can legitimately re-block on a later barrier, so
  // it must re-await until it produces a batch or reaches the end.
  do {
    if (cursor_->moveNext(&future)) {
      co_return cursor_->current();
    }
    if (!future.valid()) {
      // No future: producers are at end (or a drain boundary).
      co_return nullptr;
    }
    co_await std::move(future);
    future = velox::ContinueFuture::makeEmpty();
  } while (params_.serialExecution);

  if (cursor_->moveNext(&future)) {
    co_return cursor_->current();
  }
  VELOX_CHECK(
      !future.valid(), "Cursor re-blocked after a resolved wait-future");
  co_return nullptr;
}

folly::coro::AsyncGenerator<velox::RowVectorPtr> LocalRunner::executeImpl() {
  // Cancelling the awaiting scope cancels the tasks; the next moveNext() then
  // surfaces the task error. The callback may run on another thread, but
  // cancelTasks() is safe from any thread. Runner supplies one stable token for
  // the complete local result stream, including the write path below.
  const auto token = co_await folly::coro::co_current_cancellation_token;
  folly::CancellationCallback cancelCallback{token, [this] { cancelTasks(); }};

  if (finishWrite_) {
    co_yield makeWriteResult(co_await co_runWrite());
    co_return;
  }

  while (auto rows = co_await co_pull()) {
    co_yield std::move(rows);
  }

  // Reached end of output cleanly. Move kRunning -> kFinished under 'mutex_' so
  // it serializes with cancelTasks()/onError: the transition cannot be
  // interleaved with cancelTasks()'s read-guard-then-write and thus cannot
  // clobber, or be clobbered by, a terminal state another thread set
  // concurrently.
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_ == State::kRunning) {
      state_ = State::kFinished;
    }
  }
}

folly::coro::Task<std::optional<int64_t>> LocalRunner::co_runWrite() {
  std::vector<velox::RowVectorPtr> result;
  auto finishWrite = std::move(finishWrite_);
  std::exception_ptr drainError;
  // A write the connector carries out itself has no fragments, so there is
  // nothing to drain and the commit below is the whole operation.
  if (!fragments_.empty()) {
    try {
      while (auto rows = co_await co_pull()) {
        result.push_back(std::move(rows));
      }
    } catch (const std::exception&) {
      // Capture and handle after the handler: co_await is illegal inside a
      // catch handler, and the reap below must be awaited.
      drainError = std::current_exception();
    }
  }
  if (drainError) {
    // The drain failed: cancelTasks() (cancellation) or the task onError
    // callback already recorded the terminal state. Release the write resources
    // and rethrow the drain error without touching state_. Both cleanup steps
    // are best-effort: log their own failures but never mask the drain error.
    // co_reap() here matches what the result generator's cleanup will run. The
    // later cleanup is idempotent.
    try {
      co_await co_reap();
    } catch (const std::exception& e) {
      LOG(ERROR) << e.what()
                 << " while waiting for completion after error in write query";
    }
    try {
      std::move(finishWrite).abort().get();
    } catch (const std::exception& e) {
      LOG(ERROR) << e.what()
                 << " while aborting write after error in write query";
    }
    std::rethrow_exception(drainError);
  }

  std::optional<int64_t> rows;
  try {
    rows = std::move(finishWrite).commit(result).get();
  } catch (const std::exception&) {
    // The commit runs outside the drain, so no cancelTasks()/onError ran for
    // it; record the failure explicitly (under 'mutex_' to serialize with
    // cancelTasks()), setting error_ alongside state_ as the other error paths
    // do so a caller inspecting error_ after a failed commit sees it.
    {
      std::lock_guard<std::mutex> lock(mutex_);
      state_ = State::kError;
      error_ = std::current_exception();
    }
    throw;
  }
  // A successful commit is the point of no return: the write is durable, so
  // mark finished (under 'mutex_') even if a late cancel raced in.
  {
    std::lock_guard<std::mutex> lock(mutex_);
    state_ = State::kFinished;
  }
  co_return rows;
}

velox::RowVectorPtr LocalRunner::makeWriteResult(std::optional<int64_t> rows) {
  auto child = velox::BaseVector::create<velox::FlatVector<int64_t>>(
      velox::BIGINT(), /*size=*/1, params_.outputPool.get());
  if (rows.has_value()) {
    child->set(0, rows.value());
  } else {
    child->setNull(0, true);
  }

  return std::make_shared<velox::RowVector>(
      params_.outputPool.get(),
      velox::ROW("rows", velox::BIGINT()),
      /*nulls=*/nullptr,
      /*length=*/1,
      std::vector<velox::VectorPtr>{std::move(child)});
}

namespace {

// Returns the in-process task id of 'producer'.
std::string producerTaskId(
    const velox::exec::FixedPointOptions::ProducerAddress& producer) {
  std::string nesting;
  for (const auto& step : producer.loop.nesting) {
    nesting += fmt::format("/{}.{}", step.planNodeId, step.iteration);
  }
  return fmt::format(
      "{}{}.it{}.{}",
      producer.loop.worker,
      nesting,
      producer.iteration,
      producer.planNodeId);
}

} // namespace

velox::exec::Task::ObservedCallback LocalRunner::observedCallback() {
  if (plan_->observations().empty()) {
    return nullptr;
  }
  return [this](
             const velox::core::PlanNodeId& planNodeId,
             const velox::RowVector& partial) {
    (*observedPartials_.wlock())[planNodeId].push_back(
        velox::BaseVector::copy<velox::RowVector>(
            partial, params_.outputPool.get()));
  };
}

namespace {

// Merges 'partials', the partial rows of the ObserveNode of 'observation',
// into its values.
std::vector<velox::Variant> mergeObservation(
    const optimizer::Observation& observation,
    std::vector<velox::RowVectorPtr> partials,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    velox::memory::MemoryPool* pool) {
  if (partials.empty()) {
    partials.push_back(
        velox::RowVector::createEmpty(observation.partialType(), pool));
  }
  auto task = velox::exec::Task::create(
      fmt::format(
          "local://{}/observe.{}", queryCtx->queryId(), observation.planNodeId),
      velox::core::PlanFragment{observation.mergePlan(std::move(partials))},
      /*destination=*/0,
      queryCtx,
      velox::exec::Task::ExecutionMode::kSerial);
  std::optional<std::vector<velox::Variant>> result;
  while (auto batch = task->next()) {
    VELOX_CHECK(!result.has_value());
    VELOX_CHECK_EQ(batch->size(), 1);
    result = batch->variantAt(0).row();
  }
  VELOX_CHECK(result.has_value());
  return std::move(result.value());
}

} // namespace

Runner::ObservedValues LocalRunner::observedValues() const {
  ObservedValues result;
  for (const auto& observation : plan_->observations()) {
    std::vector<velox::RowVectorPtr> partials;
    {
      auto locked = observedPartials_.rlock();
      if (auto it = locked->find(observation.planNodeId); it != locked->end()) {
        partials = it->second;
      }
    }
    result.emplace(
        observation.name,
        mergeObservation(
            observation,
            std::move(partials),
            params_.queryCtx,
            params_.outputPool.get()));
  }
  return result;
}

const velox::exec::FixedPointOptions* LocalRunner::prepareFixedPointOptions() {
  if (std::none_of(
          fragments_.begin(), fragments_.end(), [](const auto& fragment) {
            return velox::core::PlanNode::findFirstNode<
                       velox::core::FixedPointNode>(fragment.plan.get()) !=
                nullptr;
          })) {
    return nullptr;
  }

  fixedPointOptions_ = std::make_unique<velox::exec::FixedPointOptions>();
  if (!params_.serialExecution) {
    fixedPointOptions_->iterationMaxDrivers =
        plan_->options().maxLocalPartitions;
    fixedPointExecutor_ =
        std::make_unique<folly::CPUThreadPoolExecutor>(/*numThreads=*/1);
    fixedPointOptions_->orchestrationExecutor = fixedPointExecutor_.get();

    auto verdicts = std::make_shared<velox::exec::FixedPointVerdicts>();
    fixedPointOptions_->publishVerdict =
        [verdicts](
            const velox::exec::FixedPointOptions::LoopAddress& workerZero,
            int32_t iteration,
            bool converged) {
          verdicts->publish(workerZero, iteration, converged);
        };
    fixedPointOptions_->awaitVerdict =
        [verdicts](
            const velox::exec::FixedPointOptions::LoopAddress& workerZero,
            int32_t iteration,
            folly::CancellationToken /*cancel*/) {
          return verdicts->get(workerZero, iteration);
        };
  }
  fixedPointOptions_->producerTaskId = producerTaskId;
  fixedPointOptions_->producerSplits =
      [](const velox::exec::FixedPointOptions::ProducerAddress& producer,
         const velox::core::PartitionedOutputNode& /*output*/,
         int32_t /*consumer*/,
         const folly::CancellationToken& /*cancel*/) {
        return folly::makeSemiFuture(
            velox::exec::FixedPointOptions::ProducerSplits{remoteSplit(
                velox::exec::test::LocalExchangeSource::subTaskLocation(
                    producerTaskId(producer), producer.loop.worker))});
      };
  fixedPointOptions_->subTaskId = [](const std::string& workerTaskId,
                                     int64_t counter) {
    return fmt::format("{}.sub{}", workerTaskId, counter);
  };
  return fixedPointOptions_.get();
}

void LocalRunner::start() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // A cancel or error that landed before start() leaves the runner terminal
    // with no cursor. Surface a genuine error here; for a pure cancel, return
    // without starting so the read path surfaces cooperative cancellation.
    if (error_) {
      std::rethrow_exception(error_);
    }
    if (state_ == State::kCancelled) {
      return;
    }
    VELOX_CHECK_EQ(state_, State::kInitialized);
  }

  params_.maxDrivers = plan_->options().maxLocalPartitions;
  params_.planNode = fragments_.back().plan;
  params_.serialExecution = !params_.queryCtx->isExecutorSupplied();

  params_.fixedPointOptions = prepareFixedPointOptions();
  params_.onObserved = observedCallback();
  auto cursor = velox::exec::TaskCursor::create(params_);
  makeStages(cursor->task());

  {
    std::lock_guard<std::mutex> lock(mutex_);
    // Do not adopt the cursor if a cancel or error landed while starting; that
    // would clobber the terminal state a concurrent cancelTasks()/onError set.
    if (!error_ && state_ != State::kCancelled) {
      cursor_ = std::move(cursor);
      state_ = State::kRunning;
    }
  }

  if (!cursor_) {
    // A cancel or error landed while starting, so the cursor was not adopted.
    // Cancel the just-built tasks; co_pull() then surfaces the cause under
    // 'mutex_' (a genuine error as itself, a pure cancel as cooperative
    // cancellation). Do not read error_ here: it is written by onError() under
    // the lock from a stage-task thread, so an unlocked read would race.
    cancelTasks();
  }
}

std::shared_ptr<connector::SplitSource> LocalRunner::splitSourceForScan(
    const RunnerSessionPtr& session,
    const velox::core::TableScanNode& scan,
    const std::shared_ptr<connector::PartitionType>& partitionType,
    std::optional<double> samplePercentage) {
  return splitSourceFactory_->splitSourceForScan(
      session,
      scan,
      *splitExpressionEvaluator_,
      partitionType,
      samplePercentage);
}

void LocalRunner::cancelTasks() {
  // cancelTasks() may be invoked from any thread via the cancellation callback,
  // so serialize the error/state mutation under 'mutex_' against start() (which
  // reads error_ under the same lock) and a second concurrent cancelTasks().
  std::vector<std::shared_ptr<velox::exec::Task>> tasks;
  std::exception_ptr error;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // A completed query stays finished: the cancel callback can fire after
    // execute() moved to kFinished but before it deregisters, and that late
    // cancel must neither clobber kFinished nor re-error completed tasks.
    if (state_ == State::kFinished) {
      return;
    }
    // A pure cancel records kCancelled but does NOT fabricate an error_:
    // error_ is reserved for genuine failures, so onError() (guarded by 'if
    // (error_)') can still record a real error that co-occurs with a cancel,
    // and the read path can tell cancellation apart from failure by type
    // (co_pull() surfaces OperationCancelled when cancelled-without-error).
    if (!error_) {
      state_ = State::kCancelled;
    }
    // Copy tasks under the lock to prevent use-after-free if reap() clears
    // stages_ concurrently. Snapshot error_ (may be null) and propagate a
    // genuine error to the cursor under the lock that guards cursor_.
    for (auto& stage : stages_) {
      for (auto& task : stage) {
        tasks.push_back(task);
      }
    }
    error = error_;
    if (cursor_ && error) {
      cursor_->setError(error);
    }
  }
  VELOX_CHECK(state_ != State::kInitialized);

  for (auto& task : tasks) {
    if (error) {
      task->setError(error);
    } else {
      // Clean cancel: stop the task without a caller error. terminate() still
      // marks it kCanceled with its own "Cancelled" exception, which the read
      // path translates to OperationCancelled rather than surfacing verbatim.
      (void)task->requestCancel();
    }
  }
}

folly::coro::Task<void> LocalRunner::co_reap() {
  // Cancel and join the split scope first. This is the only teardown step
  // needed when execute() was created but never pulled (state_ == kInitialized:
  // no cursor, no tasks); the loops below are then no-ops. Idempotent via
  // splitScopeJoined_. Awaited (not blockingWait), so it releases the thread
  // while it waits instead of holding it -- this is what makes teardown safe on
  // a Velox executor thread. cancelAndJoinAsync() requests cancellation on the
  // split coroutines (which check the token each iteration) so the join is
  // bounded to at most one in-flight co_getSplits() rather than draining each
  // source to noMoreSplits.
  if (!splitScopeJoined_) {
    // Mark joined before awaiting: cancelAndJoinAsync() sets the scope's own
    // joined_ once its barrier completes, even if it then rethrows a split
    // error, so the destructor must not attempt a second join.
    splitScopeJoined_ = true;
    co_await splitScope_.cancelAndJoinAsync();
  }

  // Wait for every task to stop running, then snapshot final stats while the
  // tasks are still alive. taskCompletionFuture (unlike taskDeletionFuture)
  // does not require releasing the tasks, so stats remain readable here.
  std::vector<velox::ContinueFuture> completionFutures;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& stage : stages_) {
      for (auto& task : stage) {
        completionFutures.push_back(task->taskCompletionFuture());
      }
    }
  }
  try {
    co_await folly::collectAll(std::move(completionFutures))
        .within(std::chrono::microseconds(kReapTimeoutMicros));
  } catch (const folly::FutureTimeout& e) {
    // A task did not stop within the reap budget; the stats captured below are
    // a best-effort in-progress snapshot rather than final. Surface it rather
    // than degrading silently.
    LOG(WARNING) << "LocalRunner reap timed out waiting for tasks to complete: "
                 << e.what() << ". Captured stats are best-effort.";
  }

  // Tear down: capture final stats before the tasks go away, then drop the
  // cursor and tasks and wait for their deletion so their pools are released.
  // Resetting the cursor here (releasing its output queue) is safe because
  // result batches are allocated in outputPool -- owned by the runner or the
  // caller -- which outlives the cursor, so batches the caller still holds stay
  // valid until the runner is destroyed.
  std::vector<velox::ContinueFuture> deletionFutures;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // Snapshot stats before dropping the tasks, even if the completion wait
    // timed out: the tasks are still alive here, so an in-progress snapshot is
    // better than the empty set stats() would otherwise aggregate once stages_
    // is cleared.
    if (!finalStats_.has_value()) {
      finalStats_ = aggregatedStats();
    }
    cursor_.reset();
    for (auto& stage : stages_) {
      for (auto& task : stage) {
        deletionFutures.push_back(task->taskDeletionFuture());
      }
      stage.clear();
    }
  }
  try {
    co_await folly::collectAll(std::move(deletionFutures))
        .within(std::chrono::microseconds(kReapTimeoutMicros));
  } catch (const folly::FutureTimeout&) {
    // Best effort: pools may linger briefly if a task never stops, but the reap
    // does not hang unboundedly.
  }
}

folly::coro::Task<void> LocalRunner::co_cleanupImpl() {
  // Idempotent: a second cleanup, or one after the co_runWrite() error path
  // already reaped, is a no-op.
  if (closed_) {
    co_return;
  }
  // Stop anything still running so the split coroutines and tasks wind down,
  // then reap. A clean finish is already kFinished and a failure kError; only a
  // still-running run needs cancelTasks(), which lands a benign kCancelled.
  if (state_ == State::kRunning) {
    cancelTasks();
  }
  // Teardown must not replace the execution outcome with a cleanup failure.
  // Log secondary failures and mark cleanup complete so destruction does not
  // attempt another join.
  try {
    co_await co_reap();
  } catch (const std::exception& e) {
    LOG(ERROR) << "Error during LocalRunner teardown: " << e.what();
  } catch (...) {
    LOG(ERROR) << "Non-standard exception during LocalRunner teardown";
  }
  closed_ = true;
}

namespace {
// The tasks of a partitioned loop's stage are its workers, each reading the
// others' shuffles every iteration: names them, by their task ids, with a
// FixedPointSplit on each task's FixedPointNode.
void addFixedPointSplits(
    const velox::core::PlanNode& plan,
    const std::vector<std::shared_ptr<velox::exec::Task>>& stage) {
  const auto* fixedPoint =
      velox::core::PlanNode::findFirstNode<velox::core::FixedPointNode>(&plan);
  if (fixedPoint == nullptr || !fixedPoint->readsPeers()) {
    return;
  }
  std::vector<std::string> workers;
  workers.reserve(stage.size());
  for (const auto& task : stage) {
    workers.push_back(task->taskId());
  }
  for (const auto& task : stage) {
    task->addSplit(
        fixedPoint->id(),
        velox::exec::Split(
            std::make_shared<velox::exec::FixedPointSplit>(workers)));
    task->noMoreSplits(fixedPoint->id());
  }
}

void gatherScans(
    const velox::core::PlanNodePtr& plan,
    std::vector<velox::core::TableScanNodePtr>& scans) {
  if (auto scan =
          std::dynamic_pointer_cast<const velox::core::TableScanNode>(plan)) {
    scans.push_back(scan);
    return;
  }
  if (const auto* fixedPoint = plan->as<velox::core::FixedPointNode>()) {
    // The loop feeds splits to its initial plans, which run once. The plans
    // it runs each iteration read no splits.
    for (const auto& declaration : fixedPoint->stateDeclarations()) {
      if (declaration->initialPlan() != nullptr) {
        gatherScans(declaration->initialPlan(), scans);
      }
    }
    return;
  }
  if (const auto* lookupJoin = plan->as<velox::core::IndexLookupJoinNode>()) {
    // The lookup side is not a driver source: the join operator reads it
    // through an IndexSource. Only a lookup source that asks for splits gets
    // them, and then the operator, not a TableScan, consumes them.
    gatherScans(lookupJoin->sources()[0], scans);
    if (lookupJoin->lookupSource()->tableHandle()->needsIndexSplit()) {
      scans.push_back(lookupJoin->lookupSource());
    }
    return;
  }
  for (const auto& source : plan->sources()) {
    gatherScans(source, scans);
  }
}
} // namespace

void LocalRunner::makeStages(
    const std::shared_ptr<velox::exec::Task>& lastStageTask) {
  auto sharedRunner = shared_from_this();
  // Use weak_ptr to avoid a reference cycle:
  // Task -> onError -> shared_ptr<LocalRunner> -> stages_ -> shared_ptr<Task>.
  auto onError = [weak = std::weak_ptr<LocalRunner>(sharedRunner)](
                     std::exception_ptr error) {
    auto self = weak.lock();
    if (!self) {
      return;
    }
    {
      std::lock_guard<std::mutex> lock(self->mutex_);
      if (self->error_) {
        return;
      }
      self->state_ = State::kError;
      self->error_ = std::move(error);
    }
    // Call cancelTasks() unconditionally: reading cursor_ here would race
    // start() assigning it (onError can fire from a stage task before start()
    // finishes). cancelTasks() re-locks and no-ops on a null cursor_, still
    // propagating the error to sibling tasks when the failure precedes cursor
    // creation.
    self->cancelTasks();
  };

  // Mapping from fragment id to the index of its stage, which is also its index
  // in fragments_.
  folly::F14FastMap<int32_t, int32_t> stageMap;
  for (auto fragmentIndex = 0; fragmentIndex < fragments_.size() - 1;
       ++fragmentIndex) {
    const auto& fragment = fragments_[fragmentIndex];
    {
      // Serialize stages_ mutation with cancelTasks()/reap(), which read it
      // under mutex_ and may run on a task thread (a task started below can
      // fire onError before makeStages() finishes building the rest of
      // stages_).
      std::lock_guard<std::mutex> lock(mutex_);
      stageMap[fragment.id] = static_cast<int32_t>(stages_.size());
      stages_.emplace_back();
    }

    const auto numTasks =
        fragment.numTasks(plan_->options().maxRemotePartitions);
    for (auto i = 0; i < numTasks; ++i) {
      auto taskId = fmt::format(
          "local://{}/fragment{}.{}",
          params_.queryCtx->queryId(),
          fragment.id,
          i);
      // Each task in the stage gets a distinct taskUniqueId so AssignUniqueId
      // operators across tasks produce non-overlapping ids.
      velox::core::PlanFragment taskFragment{fragment.plan};
      taskFragment.taskUniqueId = i;
      auto task = velox::exec::Task::create(
          taskId,
          std::move(taskFragment),
          i,
          params_.queryCtx,
          velox::exec::Task::ExecutionMode::kParallel,
          velox::exec::ConsumerSupplier{},
          /*memoryArbitrationPriority=*/0,
          makeSpillDiskOptions(baseSpillDirectory_, taskId),
          onError,
          observedCallback(),
          fixedPointOptions_.get());
      {
        std::lock_guard<std::mutex> lock(mutex_);
        stages_.back().push_back(task);
      }
      task->start(plan_->options().maxLocalPartitions);
    }
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    stages_.push_back({lastStageTask});
  }

  try {
    for (auto fragmentIndex = 0; fragmentIndex < fragments_.size();
         ++fragmentIndex) {
      const auto& fragment = fragments_[fragmentIndex];
      const auto& stage = stages_[fragmentIndex];

      std::vector<velox::core::TableScanNodePtr> scans;
      gatherScans(fragment.plan, scans);

      const auto& fragmentScans = plan_->scans(fragment.id);
      for (const auto& scan : scans) {
        std::shared_ptr<connector::PartitionType> partitionType;
        if (auto it = fragmentScans.groupedScans.find(scan->id());
            it != fragmentScans.groupedScans.end()) {
          partitionType = it->second;
        }
        std::optional<double> samplePercentage;
        if (auto it = fragmentScans.sampledScans.find(scan->id());
            it != fragmentScans.sampledScans.end()) {
          samplePercentage = it->second;
        }
        auto source = splitSourceForScan(
            session_, *scan, partitionType, samplePercentage);
        splitScope_.add(
            folly::coro::co_withExecutor(
                params_.queryCtx->executor(),
                co_generateAndDistributeSplits(
                    source,
                    scan->id(),
                    stage,
                    /*grouped=*/partitionType != nullptr,
                    onError,
                    session_->statsWriter())));
      }

      for (const auto& input : fragment.inputs) {
        const auto sourceStage = stageMap.at(input.producerStageId);
        for (const auto& task : stages_[sourceStage]) {
          velox::exec::ExchangeWiring::updateOutputBuffers(
              *task,
              *fragments_[sourceStage].plan,
              static_cast<int32_t>(stage.size()));
        }
      }

      for (const auto& task : stage) {
        velox::exec::ExchangeWiring::addInputSplits(
            *task,
            fragment,
            [&](int32_t producerStageId) {
              return static_cast<int32_t>(
                  stages_[stageMap.at(producerStageId)].size());
            },
            [&](int32_t producerStageId, int32_t producer) {
              return velox::exec::Split(remoteSplit(
                  stages_[stageMap.at(producerStageId)][producer]->taskId()));
            });
      }

      addFixedPointSplits(*fragment.plan, stage);
    }
  } catch (const std::exception&) {
    onError(std::current_exception());
  }
}

std::vector<velox::exec::TaskStats> LocalRunner::stats() const {
  std::lock_guard<std::mutex> lock(mutex_);
  if (finalStats_.has_value()) {
    return *finalStats_;
  }
  return aggregatedStats();
}

namespace {

// Identifies a pipeline within a task by its first operator.
std::pair<velox::core::PlanNodeId, std::string> pipelineKey(
    const velox::exec::PipelineStats& pipeline) {
  const auto& first = pipeline.operatorStats.front();
  return {first.planNodeId, first.operatorType};
}

// Adds the operator stats of 'other', another task of the same stage, to
// 'stats'. The tasks share their own pipelines, but a fixed point appends the
// pipelines of the plans it ran, and its workers run different plans, so
// pipelines are matched by their first operator rather than by position.
void addTaskStats(
    velox::exec::TaskStats& stats,
    const velox::exec::TaskStats& other) {
  folly::F14FastMap<std::pair<velox::core::PlanNodeId, std::string>, size_t>
      indices;
  for (size_t i = 0; i < stats.pipelineStats.size(); ++i) {
    if (!stats.pipelineStats[i].operatorStats.empty()) {
      VELOX_CHECK(
          indices.emplace(pipelineKey(stats.pipelineStats[i]), i).second);
    }
  }
  for (const auto& pipeline : other.pipelineStats) {
    if (pipeline.operatorStats.empty()) {
      continue;
    }
    const auto [it, inserted] =
        indices.try_emplace(pipelineKey(pipeline), stats.pipelineStats.size());
    if (inserted) {
      stats.pipelineStats.push_back(pipeline);
      continue;
    }
    auto& operators = stats.pipelineStats[it->second].operatorStats;
    VELOX_CHECK_EQ(operators.size(), pipeline.operatorStats.size());
    for (size_t op = 0; op < operators.size(); ++op) {
      operators[op].add(pipeline.operatorStats[op]);
    }
  }
}

} // namespace

std::vector<velox::exec::TaskStats> LocalRunner::aggregatedStats() const {
  std::vector<velox::exec::TaskStats> result;
  for (const auto& tasks : stages_) {
    VELOX_CHECK(!tasks.empty());

    auto stats = tasks[0]->taskStats();
    for (auto i = 1; i < tasks.size(); ++i) {
      addTaskStats(stats, tasks[i]->taskStats());
    }
    result.push_back(std::move(stats));
  }
  return result;
}

namespace {
void printCustomStats(
    const std::unordered_map<std::string, velox::RuntimeMetric>& stats,
    std::string_view indentation,
    std::ostream& stream) {
  int width = 0;
  for (const auto& entry : stats) {
    if (width < entry.first.size()) {
      width = entry.first.size();
    }
  }
  width += 3;

  // Copy to a map to get a deterministic output.
  std::map<std::string_view, velox::RuntimeMetric> orderedStats;
  for (const auto& [name, metric] : stats) {
    orderedStats[name] = metric;
  }

  for (const auto& [name, metric] : orderedStats) {
    stream << indentation << std::left << std::setw(width) << name;
    metric.printMetric(stream);
    stream << std::endl;
  }
}
} // namespace

std::string LocalRunner::printPlanWithStats(
    bool includeCustomStats,
    const std::function<void(
        const velox::core::PlanNodeId& nodeId,
        std::string_view indentation,
        std::ostream& out)>& addContext) const {
  folly::F14FastSet<velox::core::PlanNodeId> leafNodeIds;
  for (const auto& fragment : fragments_) {
    for (const auto& nodeId : fragment.plan->leafPlanNodeIds()) {
      leafNodeIds.insert(nodeId);
    }
  }

  const auto taskStats = stats();

  folly::F14FastMap<velox::core::PlanNodeId, velox::exec::PlanNodeStats>
      planNodeStats;
  for (const auto& stats : taskStats) {
    auto planStats = velox::exec::toPlanStats(stats);
    for (auto& [id, nodeStats] : planStats) {
      bool ok = planNodeStats.emplace(id, std::move(nodeStats)).second;
      VELOX_CHECK(
          ok,
          "Plan node IDs must be unique across fragments. "
          "Found duplicate ID: {}",
          id);
    }
  }

  return plan_->toString(
      true, [&](const auto& planNodeId, const auto& indentation, auto& out) {
        if (addContext != nullptr) {
          addContext(planNodeId, indentation, out);
        }

        auto statsIt = planNodeStats.find(planNodeId);
        if (statsIt != planNodeStats.end()) {
          out << indentation
              << statsIt->second.toString(leafNodeIds.contains(planNodeId))
              << std::endl;
          if (includeCustomStats) {
            printCustomStats(statsIt->second.customStats, indentation, out);
          }
        }
      });
}

} // namespace facebook::axiom::runner

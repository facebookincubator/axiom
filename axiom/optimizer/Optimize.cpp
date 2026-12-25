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

#include "axiom/optimizer/Optimize.h"

#include <functional>
#include <limits>
#include <utility>

#include <fmt/format.h>
#include <folly/OperationCancelled.h>
#include <folly/container/F14Set.h>
#include <folly/coro/Collect.h>
#include <glog/logging.h>

#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/ConnectorPushdownPass.h"
#include "axiom/optimizer/ConstantFold.h"
#include "axiom/optimizer/DecorrelatePass.h"
#include "axiom/optimizer/EmitPass.h"
#include "axiom/optimizer/EstimateLeafStatsPass.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/ExplainIo.h"
#include "axiom/optimizer/FoldMetadataAggregatePass.h"
#include "axiom/optimizer/LimitAndOrderPass.h"
#include "axiom/optimizer/LowerRepeatPass.h"
#include "axiom/optimizer/OptimizerMetrics.h"
#include "axiom/optimizer/PlanPhysicalPass.h"
#include "axiom/optimizer/PushdownAndPrunePass.h"
#include "axiom/optimizer/TableAccessHandle.h"
#include "axiom/optimizer/TranslatePass.h"
#include "velox/expression/Expr.h"

namespace facebook::axiom::optimizer {

namespace {

// Collects each Scan's base table and the conjuncts that reach it. Reads them
// off the `Filter` above the `Scan`, so the caller must have run the pushdown
// pass with `ConnectorPushdown::kSkip`, which leaves every conjunct there.
void collectScans(
    NodeCP node,
    std::vector<std::pair<BaseTableCP, ExprVector>>& tableFilters) {
  if (node->is(NodeType::kScan)) {
    tableFilters.emplace_back(node->as<Scan>()->baseTable(), ExprVector{});
    return;
  }

  if (node->is(NodeType::kFilter)) {
    const auto* filter = node->as<Filter>();
    if (filter->input()->is(NodeType::kScan)) {
      tableFilters.emplace_back(
          filter->input()->as<Scan>()->baseTable(), filter->predicates());
      return;
    }
  }

  for (auto* input : node->inputs()) {
    collectScans(input, tableFilters);
  }
}

// Sums 'estimate', a BaseTable member or accessor giving a per-scan count such
// as rows read, splits or bytes read, over the scans under 'node'. One unknown
// makes the total unknown: summing the rest would under-size the query by
// however much the unknown table contributes. Each use of a table in a query
// has its own BaseTable, so no scan is counted twice.
template <typename Estimate>
std::optional<uint64_t> totalOverScans(NodeCP node, Estimate estimate) {
  if (node->is(NodeType::kScan)) {
    return std::invoke(estimate, node->as<Scan>()->baseTable());
  }

  uint64_t total{0};
  for (NodeCP input : node->inputs()) {
    const auto count = totalOverScans(input, estimate);
    if (!count.has_value()) {
      return std::nullopt;
    }
    // Saturates: a total that wraps around would pass any limit.
    total = std::numeric_limits<uint64_t>::max() - total < *count
        ? std::numeric_limits<uint64_t>::max()
        : total + *count;
  }

  return total;
}

// Returns whether the total of 'estimate' over the scans under 'node' is known
// and at most 'limit'. A limit of 0 or less always holds.
template <typename Estimate>
bool withinLimit(NodeCP node, Estimate estimate, int64_t limit) {
  if (limit <= 0) {
    return true;
  }
  const auto total = totalOverScans(node, estimate);
  return total.has_value() && *total <= static_cast<uint64_t>(limit);
}

// Returns the workers to run the query rooted at 'node' on:
// 'smallQueryNumWorkers' when its scans are estimated to read at most
// 'smallQueryMaxScanRows', to produce at most 'smallQueryMaxSplits' and to read
// at most 'smallQueryMaxScanBytes', and 'maxWorkers' otherwise. Never returns
// more than 'maxWorkers'.
int32_t chooseNumWorkers(
    NodeCP node,
    const OptimizerOptions& options,
    int32_t maxWorkers) {
  if (options.smallQueryMaxScanRows <= 0 ||
      !withinLimit(
          node, &BaseTable::numRawInputRows, options.smallQueryMaxScanRows) ||
      !withinLimit(node, &BaseTable::numSplits, options.smallQueryMaxSplits) ||
      !withinLimit(
          node, &BaseTable::numRawInputBytes, options.smallQueryMaxScanBytes)) {
    return maxWorkers;
  }

  return std::min(options.smallQueryNumWorkers, maxWorkers);
}

// Collects the table access handles of the scans that 'node', a physical plan,
// reads grouped and that 'resolved' does not hold yet, adding them to it.
void collectGroupedScans(
    NodeCP node,
    folly::F14FastSet<const TableAccessHandle*>& resolved,
    std::vector<
        std::pair<const TableAccessHandle*, const connector::TableLayout*>>&
        scans) {
  if (node->is(NodeType::kScan)) {
    const auto* scan = node->as<Scan>();
    if (scan->groupedPartitionType() != nullptr) {
      const auto* handle = scan->scanHandle();
      VELOX_CHECK_NOT_NULL(
          handle,
          "Scan partitioning resolution needs the connector's read handle");
      if (resolved.insert(handle).second) {
        scans.emplace_back(handle, scan->baseTable()->layout());
      }
    }
    return;
  }

  for (NodeCP input : node->inputs()) {
    collectGroupedScans(input, resolved, scans);
  }
}

// Asks each scan's connector for the storage partitioning the scan can rely on
// and records the answers on the scans' TableAccessHandles. Returns true when
// an answer differs from the partitioning physical planning assumed, so the
// plan must be made again.
bool resolveScanPartitioning(
    const std::vector<
        std::pair<const TableAccessHandle*, const connector::TableLayout*>>&
        scans,
    Builder& builder,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    const OptimizerSession& session) {
  if (scans.empty()) {
    return false;
  }

  struct ScanTask {
    const TableAccessHandle* handle;
    std::shared_ptr<velox::memory::MemoryPool> evaluatorPool;
    std::unique_ptr<velox::core::ExpressionEvaluator> evaluator;
  };
  std::vector<ScanTask> tasks;
  std::vector<
      folly::coro::Task<std::shared_ptr<const connector::PartitionType>>>
      requests;
  tasks.reserve(scans.size());
  requests.reserve(scans.size());
  for (const auto& [handle, layout] : scans) {
    auto connectorSession =
        session.context()->sessionFor(layout->connectorId());
    auto evaluatorPool = queryCtx->pool()->addLeafChild(
        fmt::format("scanPartitionType{}", tasks.size()));
    auto evaluator = std::make_unique<velox::exec::SimpleExpressionEvaluator>(
        queryCtx.get(), evaluatorPool.get());
    auto* evaluatorPtr = evaluator.get();
    tasks.push_back(
        ScanTask{
            .handle = handle,
            .evaluatorPool = std::move(evaluatorPool),
            .evaluator = std::move(evaluator)});
    requests.push_back(layout->co_scanPartitionType(
        std::move(connectorSession),
        handle->readHandle->veloxHandle(),
        *evaluatorPtr));
  }

  auto start = std::chrono::steady_clock::now();
  auto results =
      session.blockingWait(folly::coro::collectAllRange(std::move(requests)));
  session.statsWriter().addTiming(
      OptimizerMetrics::kScanPartitionTypeWallNanos,
      std::chrono::steady_clock::now() - start);
  VELOX_CHECK_EQ(results.size(), tasks.size());
  bool changed = false;
  for (size_t i = 0; i < tasks.size(); ++i) {
    if (results[i] != tasks[i].handle->storagePartitionType) {
      changed = true;
      builder.setStoragePartitionType(tasks[i].handle, std::move(results[i]));
    }
  }
  return changed;
}

} // namespace

namespace {
const auto& passNames() {
  static const folly::F14FastMap<Optimizer::Pass, std::string_view> kNames = {
      {Optimizer::Pass::kTranslate, "TRANSLATE"},
      {Optimizer::Pass::kDecorrelate, "DECORRELATE"},
      {Optimizer::Pass::kLimitAndOrder, "LIMIT_AND_ORDER"},
      {Optimizer::Pass::kPushdownAndPrune, "PUSHDOWN_AND_PRUNE"},
      {Optimizer::Pass::kFoldMetadataAggregate, "FOLD_METADATA_AGGREGATE"},
      {Optimizer::Pass::kConnectorPushdown, "CONNECTOR_PUSHDOWN"},
      {Optimizer::Pass::kEstimateLeafStats, "ESTIMATE_LEAF_STATS"},
      {Optimizer::Pass::kLowerRepeat, "LOWER_REPEAT"},
      {Optimizer::Pass::kPlanPhysical, "PLAN_PHYSICAL"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(Optimizer, Pass, passNames);

Optimizer::~Optimizer() {
  if (!used_) {
    return;
  }
  // A destructor must not throw, and this one also runs while a planning
  // failure unwinds. The application's stat writer may throw, so a failed
  // write loses the sample instead.
  try {
    auto& statsWriter = session_.statsWriter();
    statsWriter.addCount(
        OptimizerMetrics::kPlanObjects,
        static_cast<int64_t>(queryCtx()->numPlanObjects()));
    statsWriter.addBytes(
        OptimizerMetrics::kArenaBytes, queryCtx()->arenaBytes());
  } catch (const std::exception& e) {
    LOG(WARNING) << "Failed to record planning memory stats: " << e.what();
  }
}

NodeCP Optimizer::planTo(
    std::optional<Pass> pass,
    PushdownAndPrunePass::ConnectorPushdown connectorPushdown,
    const MultiFragmentPlan::Options* options,
    const PassCallback& afterPass) {
  const auto cancellationToken = session_.cancellationToken();
  const auto afterEachPass = [&](Pass finishedPass, NodeCP root) {
    if (cancellationToken.isCancellationRequested()) {
      throw folly::OperationCancelled{};
    }
    if (afterPass) {
      afterPass(finishedPass, root);
    }
  };

  ConstantPlanRunner constantPlanRunner{queryCtx_};
  auto translated = TranslatePass::run(
      plan_,
      placeholderValues_,
      schema_,
      schemaResolver_,
      evaluator_,
      builder_,
      session_,
      constantPlanRunner);
  outputColumns_ = translated.outputColumns;
  outputNames_ = translated.outputNames;
  observes_ = translated.observes;
  afterEachPass(Pass::kTranslate, translated.root);
  if (pass == Pass::kTranslate) {
    return translated.root;
  }

  NodeCP node = DecorrelatePass::run(translated.root, builder_, evaluator_);
  afterEachPass(Pass::kDecorrelate, node);
  if (pass == Pass::kDecorrelate) {
    return node;
  }

  node = LimitAndOrderPass::run(node, builder_);
  afterEachPass(Pass::kLimitAndOrder, node);
  if (pass == Pass::kLimitAndOrder) {
    return node;
  }

  auto pushed = PushdownAndPrunePass::run(
      node,
      translated.outputColumns,
      builder_,
      schema_,
      evaluator_,
      session_,
      connectorPushdown);
  node = pushed.root;
  outputColumns_ = std::move(pushed.outputColumns);
  afterEachPass(Pass::kPushdownAndPrune, node);
  if (pass == Pass::kPushdownAndPrune) {
    return node;
  }

  node = FoldMetadataAggregatePass::run(node, builder_, session_, evaluator_);
  afterEachPass(Pass::kFoldMetadataAggregate, node);
  if (pass == Pass::kFoldMetadataAggregate) {
    return node;
  }

  if (translated.connectorPushdownSupported) {
    node = ConnectorPushdownPass::run(
        node, builder_, schema_, schemaResolver_, session_, evaluator_);
    afterEachPass(Pass::kConnectorPushdown, node);
  }
  if (pass == Pass::kConnectorPushdown) {
    return node;
  }

  if (session_.options().useFilteredTableStats) {
    node = EstimateLeafStatsPass::run(
        node, outputColumns_, builder_, evaluator_, queryCtx_, session_);
    afterEachPass(Pass::kEstimateLeafStats, node);
  }
  if (pass == Pass::kEstimateLeafStats) {
    return node;
  }

  if (translated.hasRepeat) {
    node = LowerRepeatPass::run(
        node, builder_, evaluator_, session_.options().recursionLimit);
    afterEachPass(Pass::kLowerRepeat, node);
  }
  if (pass == Pass::kLowerRepeat) {
    return node;
  }

  VELOX_CHECK_NOT_NULL(options, "Physical planning needs plan options");

  // Decide the width before physical planning, which reads maxRemotePartitions
  // to shape exchanges and to cost broadcasts. A write keeps the full width:
  // one that reads little can still need more memory than one worker has, as in
  // an aggregation into many groups.
  planOptions_ = *options;
  if (!plan_.is(logical_plan::NodeKind::kTableWrite)) {
    planOptions_.maxRemotePartitions = chooseNumWorkers(
        node, session_.options(), options->maxRemotePartitions);
  }

  // Physical planning assumes each table's declared bucketing. The connector
  // confirms it only for the scans the chosen plan reads grouped, and a scan it
  // answers differently for is planned again. Each scan is asked at most once.
  const NodeCP logical = node;
  folly::F14FastSet<const TableAccessHandle*> resolved;
  std::vector<
      std::pair<const TableAccessHandle*, const connector::TableLayout*>>
      groupedScans;
  do {
    node = PlanPhysicalPass::run(
        logical,
        builder_,
        evaluator_,
        estimateProvider_,
        session_,
        session_.options(),
        planOptions_.maxRemotePartitions,
        planOptions_.maxLocalPartitions);
    groupedScans.clear();
    collectGroupedScans(node, resolved, groupedScans);
  } while (
      resolveScanPartitioning(groupedScans, builder_, queryCtx_, session_));
  afterEachPass(Pass::kPlanPhysical, node);
  return node;
}

Optimizer::DebugPlan Optimizer::debugPlanTo(
    const MultiFragmentPlan::Options& options,
    std::optional<Pass> pass) {
  markUsed();
  NodeCP root = planTo(
      pass,
      PushdownAndPrunePass::ConnectorPushdown::kOffer,
      &options,
      /*afterPass=*/nullptr);

  // Before leaf statistics are read the numbers are not the ones planning goes
  // on, so no estimate is offered at all.
  if (pass.has_value() && *pass < Pass::kEstimateLeafStats) {
    return {root, nullptr};
  }

  return {
      root, [this](NodeCP node) { return estimateProvider_.estimate(node); }};
}

PlanAndStats Optimizer::optimize(const MultiFragmentPlan::Options& options) {
  return optimize(options, /*afterPass=*/nullptr);
}

PlanAndStats Optimizer::optimize(
    const MultiFragmentPlan::Options& options,
    const PassCallback& afterPass) {
  markUsed();

  NodeCP planned = planTo(
      /*pass=*/std::nullopt,
      PushdownAndPrunePass::ConnectorPushdown::kOffer,
      &options,
      afterPass);

  EmitPass::Result emitted = EmitPass::run(
      planned,
      outputColumns_,
      outputNames_,
      session_,
      evaluator_,
      estimateProvider_,
      planOptions_,
      observes_);

  PlanAndStats result;
  result.plan = std::make_shared<MultiFragmentPlan>(
      std::move(emitted.stages),
      std::move(emitted.scans),
      planOptions_,
      std::move(emitted.observations));
  result.finishWrite = std::move(emitted.finishWrite);
  result.prediction = std::move(emitted.prediction);

  // The plan's output must have one column per logical-plan output column. A
  // TableWrite root emits write-stats rows instead of the query columns, so it
  // is exempt.
  if (!plan_.is(logical_plan::NodeKind::kTableWrite)) {
    const auto& veloxOutput =
        result.plan->stagePlan().root().plan->outputType();
    VELOX_CHECK(
        veloxOutput->equivalent(*plan_.outputType()),
        "Plan output type does not match the logical plan output type: {} vs {}",
        veloxOutput->toString(),
        plan_.outputType()->toString());
  }

  return result;
}

std::string Optimizer::explainIo(
    std::optional<CatalogSchemaTableName> outputTable) {
  markUsed();

  // The filters are not offered to the connector: the report is what the query
  // applies to each table, not how some connector would read it.
  NodeCP pushed = planTo(
      Pass::kPushdownAndPrune,
      PushdownAndPrunePass::ConnectorPushdown::kSkip,
      /*options=*/nullptr,
      /*afterPass=*/nullptr);

  std::vector<std::pair<BaseTableCP, ExprVector>> tableFilters;
  collectScans(pushed, tableFilters);
  return optimizer::explainIo(tableFilters, std::move(outputTable));
}

QueryStats Optimizer::estimateQueryStats() {
  markUsed();

  NodeCP root = planTo(
      Pass::kEstimateLeafStats,
      PushdownAndPrunePass::ConnectorPushdown::kOffer,
      /*options=*/nullptr,
      /*afterPass=*/nullptr);

  const Estimate& estimate = estimateProvider_.estimate(root);

  const auto& columns = outputColumns_;
  const auto& names = outputNames_;
  VELOX_CHECK_EQ(columns.size(), names.size());

  QueryStats result;
  result.cardinality = estimate.cardinality;
  result.columns.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    // `value` returns the estimator's post-filter refined constraint, falling
    // back to the column's own Value for columns it did not refine.
    const Value& columnValue = value(estimate.constraints, columns[i]);
    result.columns.push_back(
        {.name = names[i],
         .type = columnValue.type,
         .nullFraction = columnValue.nullFraction,
         .distinctCount = columnValue.cardinality,
         .avgSizeInBytes = columnValue.avgSizeInBytes,
         .min = columnValue.min,
         .max = columnValue.max});
  }
  return result;
}

} // namespace facebook::axiom::optimizer

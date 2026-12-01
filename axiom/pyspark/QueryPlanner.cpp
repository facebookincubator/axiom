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

#include "axiom/pyspark/QueryPlanner.h"
#include "axiom/optimizer/OptimizerOptions.h"

#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include "axiom/application/Explain.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/Optimize.h"
#include "velox/expression/Expr.h"

using namespace facebook;

namespace axiom::collagen {
namespace {

// Returns the root of 'plan' if it creates a table, else nullptr.
const facebook::axiom::logical_plan::TableWriteNode* FOLLY_NULLABLE
createTableNode(const facebook::axiom::logical_plan::LogicalPlanNode& plan) {
  using namespace facebook::axiom::logical_plan;
  if (!plan.is(NodeKind::kTableWrite)) {
    return nullptr;
  }
  const auto* writeNode = plan.as<TableWriteNode>();
  return writeNode->writeKind() == WriteKind::kCreate ? writeNode : nullptr;
}

// Creates the table 'writeNode' writes, with 'options'.
facebook::axiom::connector::TablePtr createTable(
    const facebook::axiom::connector::ConnectorContextPtr& connectorContext,
    const facebook::axiom::logical_plan::TableWriteNode& writeNode,
    const folly::F14FastMap<std::string, velox::Variant>& options,
    bool explain) {
  const auto& connectorId = writeNode.connectorId();
  auto* metadata =
      facebook::axiom::connector::ConnectorMetadata::metadata(connectorId);

  // Build the table schema from column names and column expressions
  const auto& columnNames = writeNode.columnNames();
  const auto& columnExpressions = writeNode.columnExpressions();

  std::vector<std::string> schemaNames;
  std::vector<velox::TypePtr> schemaTypes;
  schemaNames.reserve(columnNames.size());
  schemaTypes.reserve(columnExpressions.size());

  for (size_t i = 0; i < columnNames.size(); ++i) {
    schemaNames.push_back(columnNames[i]);
    schemaTypes.push_back(columnExpressions[i]->type());
  }

  auto tableSchema = velox::ROW(std::move(schemaNames), std::move(schemaTypes));

  auto session = connectorContext->sessionFor(connectorId);
  auto table = folly::coro::blockingWait(metadata->co_createTable(
      session,
      writeNode.tableName(),
      facebook::axiom::connector::TableDefinition::create(tableSchema, options),
      /*ifNotExists=*/false,
      explain));
  VELOX_CHECK_NOT_NULL(table);
  return table;
}

} // namespace

QueryPlanner::QueryPlanner(
    facebook::axiom::logical_plan::LogicalPlanNodePtr logicalPlan,
    folly::F14FastMap<std::string, velox::Variant> tableOptions,
    velox::memory::MemoryPool* pool,
    std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
        functionRegistry,
    facebook::axiom::optimizer::MultiFragmentPlan::Options options,
    std::shared_ptr<velox::core::QueryCtx> queryCtx,
    facebook::axiom::connector::Properties optimizerProperties,
    facebook::axiom::connector::ConnectorContextPtr connectorContext)
    : logicalPlan_{std::move(logicalPlan)},
      tableOptions_{std::move(tableOptions)},
      pool_{pool},
      functionRegistry_{std::move(functionRegistry)},
      options_{std::move(options)},
      queryCtx_{std::move(queryCtx)},
      optimizerProperties_{std::move(optimizerProperties)},
      connectorContext_{std::move(connectorContext)} {}

template <typename Operation>
auto QueryPlanner::withOptimizer(bool explain, Operation&& operation) const {
  auto optimizerOptions =
      facebook::axiom::optimizer::OptimizerOptions::from(optimizerProperties_);
  optimizerOptions.explain = explain;

  auto allocator = std::make_unique<velox::HashStringAllocator>(pool_);
  auto context =
      std::make_unique<facebook::axiom::optimizer::QueryGraphContext>(
          *allocator, optimizerOptions.maxPlanObjects, functionRegistry_);
  facebook::axiom::optimizer::queryCtx() = context.get();
  SCOPE_EXIT {
    facebook::axiom::optimizer::queryCtx() = nullptr;
  };

  auto schemaResolver =
      std::make_shared<facebook::axiom::connector::SchemaResolver>(
          facebook::axiom::connector::ConnectorMetadataRegistry::global());

  // A create plans its writes against the table it creates.
  if (const auto* writeNode = createTableNode(*logicalPlan_)) {
    auto table =
        createTable(connectorContext_, *writeNode, tableOptions_, explain);
    schemaResolver->setTargetTable(
        writeNode->connectorId(), writeNode->tableName(), std::move(table));
  }

  velox::exec::SimpleExpressionEvaluator evaluator(queryCtx_.get(), pool_);
  auto optimizerSession =
      std::make_shared<facebook::axiom::optimizer::OptimizerSession>(
          connectorContext_,
          functionRegistry_,
          std::make_shared<velox::NoopRuntimeStatWriter>(),
          optimizerProperties_,
          std::move(optimizerOptions));
  facebook::axiom::optimizer::Optimizer optimizer(
      *logicalPlan_, *schemaResolver, *optimizerSession, evaluator, queryCtx_);
  return operation(optimizer);
}

facebook::axiom::optimizer::PlanAndStats QueryPlanner::toPlan(
    bool explain) const {
  return withOptimizer(
      explain, [&](facebook::axiom::optimizer::Optimizer& optimizer) {
        return optimizer.optimize(options_);
      });
}

std::string QueryPlanner::explain(
    const facebook::axiom::ExplainOptions& options) const {
  using facebook::axiom::ExplainOptions;
  using facebook::axiom::application::Explain;
  using facebook::axiom::optimizer::Optimizer;
  VELOX_CHECK(
      !options.analyze,
      "EXPLAIN ANALYZE must run the query, which QueryPlanner does not do");

  switch (options.type) {
    case ExplainOptions::Type::kLogical:
      return Explain::logical(*logicalPlan_, options.format);
    case ExplainOptions::Type::kOptimized:
      return withOptimizer(/*explain=*/true, [&](Optimizer& optimizer) {
        return Explain::optimized(optimizer, options_, options.settings);
      });
    case ExplainOptions::Type::kExecutable:
      return Explain::executable(
          toPlan(/*explain=*/true), options.format, options.settings);
    case ExplainOptions::Type::kIo:
      return withOptimizer(/*explain=*/true, [&](Optimizer& optimizer) {
        return Explain::io(optimizer, *logicalPlan_);
      });
    case ExplainOptions::Type::kValidate:
      // A query that translated to a logical plan is valid.
      return "true";
    case ExplainOptions::Type::kGraph:
      VELOX_UNREACHABLE("TYPE GRAPH must be rejected before planning");
  }
  VELOX_UNREACHABLE();
}

} // namespace axiom::collagen

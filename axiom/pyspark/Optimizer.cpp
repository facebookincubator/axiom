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

#include "axiom/pyspark/Optimizer.h"
#include "axiom/optimizer/OptimizerOptions.h"

#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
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

// Creates a table with connector metadata.
facebook::axiom::connector::TablePtr createTable(
    const facebook::axiom::connector::ConnectorContextPtr& connectorContext,
    const facebook::axiom::logical_plan::TableWriteNode& writeNode) {
  const auto& connectorId = writeNode.connectorId();
  auto* metadata =
      facebook::axiom::connector::ConnectorMetadata::metadata(connectorId);

  // Convert string options to velox::Variant options
  folly::F14FastMap<std::string, velox::Variant> options;
  for (const auto& [key, value] : writeNode.options()) {
    options[key] = velox::Variant(value);
  }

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
      /*explain=*/false));
  VELOX_CHECK_NOT_NULL(table);
  return table;
}

} // namespace

facebook::axiom::optimizer::PlanAndStats optimize(
    const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
    velox::memory::MemoryPool* pool,
    const std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>&
        functionRegistry,
    const facebook::axiom::optimizer::MultiFragmentPlan::Options& options,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    facebook::axiom::connector::Properties optimizerProperties,
    facebook::axiom::connector::ConnectorProperties connectorProperties) {
  auto optimizerOptions =
      facebook::axiom::optimizer::OptimizerOptions::from(optimizerProperties);

  // Set up thread local structures.
  auto allocator = std::make_unique<velox::HashStringAllocator>(pool);
  auto context =
      std::make_unique<facebook::axiom::optimizer::QueryGraphContext>(
          *allocator, optimizerOptions.maxPlanObjects, functionRegistry);
  facebook::axiom::optimizer::queryCtx() = context.get();
  SCOPE_EXIT {
    facebook::axiom::optimizer::queryCtx() = nullptr;
  };

  auto connectorContext = std::make_shared<
      facebook::axiom::connector::ConnectorContext>(
      queryCtx->queryId(),
      /*user=*/"pyspark-optimizer",
      std::move(connectorProperties),
      facebook::axiom::connector::ConnectorContext::noopStatWriterProvider(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());

  auto schemaResolver =
      std::make_shared<facebook::axiom::connector::SchemaResolver>(
          facebook::axiom::connector::ConnectorMetadataRegistry::global());

  // Check if this is a CREATE TABLE operation and set up schema resolver.
  if (const auto* writeNode = createTableNode(*logicalPlan)) {
    auto table = createTable(connectorContext, *writeNode);
    schemaResolver->setTargetTable(
        writeNode->connectorId(), writeNode->tableName(), std::move(table));
  }

  velox::exec::SimpleExpressionEvaluator evaluator(queryCtx.get(), pool);
  auto optimizerSession =
      std::make_shared<facebook::axiom::optimizer::OptimizerSession>(
          connectorContext,
          functionRegistry,
          std::make_shared<velox::NoopRuntimeStatWriter>(),
          std::move(optimizerProperties),
          std::move(optimizerOptions));
  return facebook::axiom::optimizer::Optimizer(
             *logicalPlan,
             *schemaResolver,
             *optimizerSession,
             evaluator,
             queryCtx)
      .optimize(options);
}

} // namespace axiom::collagen

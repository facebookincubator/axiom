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
#include "axiom/application/DdlExecutor.h"
#include "axiom/application/Explain.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/Optimize.h"
#include "velox/expression/Expr.h"

using namespace facebook;

namespace axiom::collagen {

QueryPlanner::QueryPlanner(
    facebook::axiom::logical_plan::LogicalPlanNodePtr logicalPlan,
    std::shared_ptr<const facebook::axiom::logical_plan::CreateTableAsStatement>
        createTableAs,
    velox::memory::MemoryPool* pool,
    std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
        functionRegistry,
    facebook::axiom::optimizer::MultiFragmentPlan::Options options,
    std::shared_ptr<velox::core::QueryCtx> queryCtx,
    facebook::axiom::connector::Properties optimizerProperties,
    facebook::axiom::connector::ConnectorContextPtr connectorContext)
    : logicalPlan_{std::move(logicalPlan)},
      createTableAs_{std::move(createTableAs)},
      pool_{pool},
      functionRegistry_{std::move(functionRegistry)},
      options_{std::move(options)},
      queryCtx_{std::move(queryCtx)},
      optimizerProperties_{std::move(optimizerProperties)},
      connectorContext_{std::move(connectorContext)} {
  VELOX_CHECK(
      createTableAs_ == nullptr || createTableAs_->plan() == logicalPlan_);
}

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

  // A create plans its write against the table it stages.
  if (createTableAs_ != nullptr) {
    auto table = folly::coro::blockingWait(
        facebook::axiom::application::DdlExecutor::co_createTable(
            *createTableAs_, *connectorContext_, queryCtx_, explain));
    schemaResolver->setTargetTable(
        std::string(createTableAs_->connectorId()),
        createTableAs_->tableName(),
        std::move(table));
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
  }
  VELOX_UNREACHABLE();
}

} // namespace axiom::collagen

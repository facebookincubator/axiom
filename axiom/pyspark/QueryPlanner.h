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

#include <string>

#include "axiom/common/ExplainOptions.h"
#include "axiom/connectors/ConnectorContext.h"
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/logical_plan/DdlStatement.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "velox/common/memory/Memory.h"
#include "velox/core/QueryCtx.h"

namespace axiom::collagen {

/// Plans one query with the Axiom optimizer (axiom/optimizer).
class QueryPlanner {
 public:
  /// @param logicalPlan The query's logical plan.
  /// @param createTableAs The CREATE TABLE AS statement whose plan is
  /// 'logicalPlan', if the plan creates its table. Planning stages that table
  /// first. Nullptr for any other plan.
  /// @param pool Memory pool for the structures the optimizer allocates.
  /// @param functionRegistry Function semantics to plan with.
  /// @param options How many workers and threads the plan runs on.
  /// @param queryCtx The query's QueryCtx, which execution uses too, so
  /// constant expressions evaluate as they would there.
  /// @param optimizerProperties The optimizer's session properties.
  /// @param connectorContext The query's connector context, which execution
  /// shares.
  QueryPlanner(
      ::facebook::axiom::logical_plan::LogicalPlanNodePtr logicalPlan,
      std::shared_ptr<
          const ::facebook::axiom::logical_plan::CreateTableAsStatement>
          createTableAs,
      ::facebook::velox::memory::MemoryPool* pool,
      std::shared_ptr<const ::facebook::axiom::optimizer::FunctionRegistry>
          functionRegistry,
      ::facebook::axiom::optimizer::MultiFragmentPlan::Options options,
      std::shared_ptr<::facebook::velox::core::QueryCtx> queryCtx,
      ::facebook::axiom::connector::Properties optimizerProperties,
      ::facebook::axiom::connector::ConnectorContextPtr connectorContext);

  /// Returns the query's Velox plan fragments. 'explain' is true when the plan
  /// is only explained: connectors skip the side effects of creating a table
  /// and beginning a write.
  ::facebook::axiom::optimizer::PlanAndStats toPlan(bool explain) const;

  /// Returns what EXPLAIN prints for the query with 'options', which must pass
  /// Explain::check and must not analyze. Planning it has no side effects.
  std::string explain(const ::facebook::axiom::ExplainOptions& options) const;

 private:
  // Sets up an optimizer for the query, with 'explain' as toPlan() describes,
  // and returns what 'operation' returns when called with it.
  template <typename Operation>
  auto withOptimizer(bool explain, Operation&& operation) const;

  ::facebook::axiom::logical_plan::LogicalPlanNodePtr logicalPlan_;
  std::shared_ptr<const ::facebook::axiom::logical_plan::CreateTableAsStatement>
      createTableAs_;
  ::facebook::velox::memory::MemoryPool* pool_;
  std::shared_ptr<const ::facebook::axiom::optimizer::FunctionRegistry>
      functionRegistry_;
  ::facebook::axiom::optimizer::MultiFragmentPlan::Options options_;
  std::shared_ptr<::facebook::velox::core::QueryCtx> queryCtx_;
  ::facebook::axiom::connector::Properties optimizerProperties_;
  ::facebook::axiom::connector::ConnectorContextPtr connectorContext_;
};

} // namespace axiom::collagen

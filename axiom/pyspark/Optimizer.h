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

#include <folly/container/F14Map.h>

#include "axiom/connectors/ConnectorContext.h"
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "velox/common/memory/Memory.h"
#include "velox/core/QueryCtx.h"
#include "velox/type/Variant.h"

namespace axiom::collagen {

/// Takes an Axiom logical plan as input and returns optimized Velox physical
/// plan fragments using Axiom (axiom/optimizer).
///
/// @param logicalPlan The input logical plan.
/// @param tableOptions The options of the table a create writes, such as its
/// format and partition columns.
/// @param pool Memory pool to be used for allocating structures required by the
/// query optimizer.
/// @param functionRegistry Function semantics to plan with.
/// @param options How many workers and threads the plan runs on.
/// @param queryCtx The query's QueryCtx, which execution uses too, so constant
/// expressions evaluate as they would there.
/// @param optimizerProperties The optimizer's session properties.
/// @param connectorContext The query's connector context, which execution
/// shares.
::facebook::axiom::optimizer::PlanAndStats optimize(
    const ::facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
    const folly::F14FastMap<std::string, ::facebook::velox::Variant>&
        tableOptions,
    ::facebook::velox::memory::MemoryPool* pool,
    const std::shared_ptr<const ::facebook::axiom::optimizer::FunctionRegistry>&
        functionRegistry,
    const ::facebook::axiom::optimizer::MultiFragmentPlan::Options& options,
    const std::shared_ptr<::facebook::velox::core::QueryCtx>& queryCtx,
    ::facebook::axiom::connector::Properties optimizerProperties,
    const ::facebook::axiom::connector::ConnectorContextPtr& connectorContext);
} // namespace axiom::collagen

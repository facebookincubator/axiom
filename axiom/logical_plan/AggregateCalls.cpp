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

#include "axiom/logical_plan/AggregateCalls.h"

#include "velox/common/base/Exceptions.h"
#include "velox/exec/Aggregate.h"
#include "velox/parse/Expressions.h"

#include <optional>
#include <string_view>

namespace facebook::axiom::logical_plan {

using namespace facebook::velox;

namespace {

// Appends the aggregate calls in 'expr' not in 'seen' to 'calls'.
// 'enclosingAggregate' names the aggregate call 'expr' is part of, if any; an
// aggregate call inside it, such as max(x) in sum(max(x)), fails.
void collectCalls(
    const core::ExprPtr& expr,
    std::vector<ExprApi>& calls,
    core::ExprSet& seen,
    std::optional<std::string_view> enclosingAggregate);

// Searches the inputs of 'expr' for aggregate calls.
void collectInputCalls(
    const core::ExprPtr& expr,
    std::vector<ExprApi>& calls,
    core::ExprSet& seen,
    std::optional<std::string_view> enclosingAggregate) {
  for (const auto& input : expr->inputs()) {
    collectCalls(input, calls, seen, enclosingAggregate);
  }
}

// Appends aggregate call 'call', named 'name', to 'calls' unless it is in
// 'seen'. Its inputs, FILTER and ORDER BY keys must not contain aggregate
// calls.
void addCall(
    const core::ExprPtr& call,
    std::string_view name,
    std::vector<ExprApi>& calls,
    core::ExprSet& seen,
    std::optional<std::string_view> enclosingAggregate) {
  if (enclosingAggregate.has_value()) {
    VELOX_USER_FAIL(
        "Cannot nest aggregations inside aggregation: {}", *enclosingAggregate);
  }
  collectInputCalls(call, calls, seen, name);
  if (const auto* aggregate = call->as<core::AggregateCallExpr>()) {
    if (aggregate->filter() != nullptr) {
      collectCalls(aggregate->filter(), calls, seen, name);
    }
    for (const auto& key : aggregate->orderBy()) {
      collectCalls(key.expr, calls, seen, name);
    }
  }
  if (seen.emplace(call).second) {
    calls.emplace_back(call);
  }
}

void collectCalls(
    const core::ExprPtr& expr,
    std::vector<ExprApi>& calls,
    core::ExprSet& seen,
    std::optional<std::string_view> enclosingAggregate) {
  switch (expr->kind()) {
    case core::IExpr::Kind::kInput:
      return;
    case core::IExpr::Kind::kFieldAccess:
      // Field access can wrap any expression (e.g. 'max(x).y'), so recurse
      // into children to find aggregates nested under a dereference.
      collectInputCalls(expr, calls, seen, enclosingAggregate);
      return;
    case core::IExpr::Kind::kAggregate:
      addCall(
          expr,
          expr->as<core::AggregateCallExpr>()->name(),
          calls,
          seen,
          enclosingAggregate);
      return;
    case core::IExpr::Kind::kCall: {
      // Plain CallExpr that is registered as an aggregate (no DISTINCT/FILTER/
      // ORDER BY). This happens for simple aggregates like count(*).
      const auto& name = expr->as<core::CallExpr>()->name();
      if (exec::getAggregateFunctionEntry(name)) {
        addCall(expr, name, calls, seen, enclosingAggregate);
      } else {
        collectInputCalls(expr, calls, seen, enclosingAggregate);
      }
      return;
    }
    case core::IExpr::Kind::kCast:
      collectCalls(
          expr->as<core::CastExpr>()->input(), calls, seen, enclosingAggregate);
      return;
    case core::IExpr::Kind::kConstant:
    case core::IExpr::Kind::kPlaceholder:
      return;
    case core::IExpr::Kind::kLambda:
      // TODO: Reject aggregates in lambda expressions.
      return;
    case core::IExpr::Kind::kSubquery:
      // TODO: Handle aggregates in subqueries.
      return;
    case core::IExpr::Kind::kWindow: {
      // Recurse into function inputs, partition keys, order by keys, and frame
      // bounds to find nested aggregates. A RANGE offset frame bound is
      // rewritten to `<order_by> +/- <offset>`, so it embeds the ORDER BY
      // expression and can carry an aggregate.
      auto* window = expr->as<core::WindowCallExpr>();
      collectInputCalls(expr, calls, seen, enclosingAggregate);
      for (const auto& key : window->partitionKeys()) {
        collectCalls(key, calls, seen, enclosingAggregate);
      }
      for (const auto& key : window->orderByKeys()) {
        collectCalls(key.expr, calls, seen, enclosingAggregate);
      }
      if (window->frame().has_value()) {
        if (window->frame()->startValue) {
          collectCalls(
              window->frame()->startValue, calls, seen, enclosingAggregate);
        }
        if (window->frame()->endValue) {
          collectCalls(
              window->frame()->endValue, calls, seen, enclosingAggregate);
        }
      }
      return;
    }
    case core::IExpr::Kind::kConcat:
      collectInputCalls(expr, calls, seen, enclosingAggregate);
      return;
    default:
      VELOX_UNSUPPORTED(
          "Unsupported expression kind in an aggregate call search: {}",
          expr->toString());
  }
}

} // namespace

void AggregateCalls::collect(const ExprApi& expr) {
  collectCalls(expr.expr(), calls_, seen_, std::nullopt);
  if (expr.alias().has_value() && !calls_.empty() &&
      calls_.back().expr().get() == expr.expr().get()) {
    calls_.back() = calls_.back().as(expr.alias().value());
  }
}

} // namespace facebook::axiom::logical_plan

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

#include "velox/exec/Aggregate.h"
#include "velox/parse/Expressions.h"

namespace facebook::axiom::logical_plan {

using namespace facebook::velox;

namespace {

// Appends the aggregate calls in 'expr' not in 'seen' to 'calls'.
void collectCalls(
    const core::ExprPtr& expr,
    std::vector<ExprApi>& calls,
    core::ExprSet& seen) {
  switch (expr->kind()) {
    case core::IExpr::Kind::kInput:
      return;
    case core::IExpr::Kind::kFieldAccess:
      // Field access can wrap any expression (e.g. 'max(x).y'), so recurse
      // into children to find aggregates nested under a dereference.
      for (const auto& input : expr->inputs()) {
        collectCalls(input, calls, seen);
      }
      return;
    case core::IExpr::Kind::kAggregate: {
      if (seen.emplace(expr).second) {
        calls.emplace_back(expr);
      }
      return;
    }
    case core::IExpr::Kind::kCall: {
      // Plain CallExpr that is registered as an aggregate (no DISTINCT/FILTER/
      // ORDER BY). This happens for simple aggregates like count(*).
      if (exec::getAggregateFunctionEntry(expr->as<core::CallExpr>()->name())) {
        if (seen.emplace(expr).second) {
          calls.emplace_back(expr);
        }
      } else {
        for (const auto& input : expr->inputs()) {
          collectCalls(input, calls, seen);
        }
      }
      return;
    }
    case core::IExpr::Kind::kCast:
      collectCalls(expr->as<core::CastExpr>()->input(), calls, seen);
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
      for (const auto& input : window->inputs()) {
        collectCalls(input, calls, seen);
      }
      for (const auto& key : window->partitionKeys()) {
        collectCalls(key, calls, seen);
      }
      for (const auto& key : window->orderByKeys()) {
        collectCalls(key.expr, calls, seen);
      }
      if (window->frame().has_value()) {
        if (window->frame()->startValue) {
          collectCalls(window->frame()->startValue, calls, seen);
        }
        if (window->frame()->endValue) {
          collectCalls(window->frame()->endValue, calls, seen);
        }
      }
      return;
    }
    case core::IExpr::Kind::kConcat:
      for (const auto& input : expr->inputs()) {
        collectCalls(input, calls, seen);
      }
      return;
    default:
      VELOX_UNSUPPORTED(
          "Unsupported expression kind in an aggregate call search: {}",
          expr->toString());
  }
}

} // namespace

void AggregateCalls::collect(const ExprApi& expr) {
  collectCalls(expr.expr(), calls_, seen_);
  if (expr.alias().has_value() && !calls_.empty() &&
      calls_.back().expr().get() == expr.expr().get()) {
    calls_.back() = calls_.back().as(expr.alias().value());
  }
}

} // namespace facebook::axiom::logical_plan

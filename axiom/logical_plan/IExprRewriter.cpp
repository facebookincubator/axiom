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

#include "axiom/logical_plan/IExprRewriter.h"

#include <unordered_set>

namespace facebook::axiom::logical_plan {

using namespace facebook::velox;

// static
core::ExprPtr IExprRewriter::rewriteInputs(
    const core::ExprPtr& expr,
    const std::function<core::ExprPtr(const core::ExprPtr&)>& rewrite) {
  bool changed{false};
  const auto apply = [&](const core::ExprPtr& input) {
    auto result = rewrite(input);
    changed |= result.get() != input.get();
    return result;
  };

  if (const auto* lambda = expr->as<core::LambdaExpr>()) {
    auto body = apply(lambda->body());
    return changed ? std::make_shared<core::LambdaExpr>(
                         lambda->arguments(), std::move(body))
                   : expr;
  }

  std::vector<core::ExprPtr> newInputs;
  newInputs.reserve(expr->inputs().size());
  for (const auto& input : expr->inputs()) {
    newInputs.push_back(apply(input));
  }

  const auto applyToSortKeys = [&](const std::vector<core::SortKey>& keys) {
    std::vector<core::SortKey> newKeys;
    newKeys.reserve(keys.size());
    for (const auto& key : keys) {
      newKeys.push_back({apply(key.expr), key.ascending, key.nullsFirst});
    }
    return newKeys;
  };

  if (const auto* aggregate = expr->as<core::AggregateCallExpr>()) {
    auto filter =
        aggregate->filter() != nullptr ? apply(aggregate->filter()) : nullptr;
    auto orderBy = applyToSortKeys(aggregate->orderBy());
    return changed ? std::make_shared<core::AggregateCallExpr>(
                         aggregate->name(),
                         std::move(newInputs),
                         aggregate->isDistinct(),
                         std::move(filter),
                         std::move(orderBy),
                         aggregate->alias())
                   : expr;
  }

  if (!expr->is(core::IExpr::Kind::kWindow)) {
    return changed ? expr->replaceInputs(std::move(newInputs)) : expr;
  }

  const auto* window = expr->as<core::WindowCallExpr>();

  std::vector<core::ExprPtr> newPartitionKeys;
  newPartitionKeys.reserve(window->partitionKeys().size());
  for (const auto& key : window->partitionKeys()) {
    newPartitionKeys.push_back(apply(key));
  }

  auto newOrderByKeys = applyToSortKeys(window->orderByKeys());

  // A RANGE offset bound is rewritten to `<order_by> +/- <offset>`, so it can
  // reference the same columns as the ORDER BY key.
  std::optional<core::WindowCallExpr::Frame> newFrame = window->frame();
  if (newFrame.has_value()) {
    if (newFrame->startValue) {
      newFrame->startValue = apply(newFrame->startValue);
    }
    if (newFrame->endValue) {
      newFrame->endValue = apply(newFrame->endValue);
    }
  }

  if (!changed) {
    return expr;
  }
  return std::make_shared<core::WindowCallExpr>(
      window->name(),
      std::move(newInputs),
      std::move(newPartitionKeys),
      std::move(newOrderByKeys),
      std::move(newFrame),
      window->isIgnoreNulls(),
      window->alias());
}

// static
core::ExprPtr IExprRewriter::replace(
    const core::ExprPtr& expr,
    const core::ExprMap<core::ExprPtr>& replacements,
    const std::function<void(const core::FieldAccessExpr&)>&
        onUnreplacedField) {
  if (auto it = replacements.find(expr); it != replacements.end()) {
    return it->second;
  }

  auto result = rewriteInputs(expr, [&](const core::ExprPtr& input) {
    return replace(input, replacements, onUnreplacedField);
  });

  if (result == expr && onUnreplacedField &&
      expr->is(core::IExpr::Kind::kFieldAccess)) {
    onUnreplacedField(*expr->as<core::FieldAccessExpr>());
  }

  return result;
}

namespace {

// 'lambdaArguments' holds the arguments of the lambdas enclosing 'expr'.
core::ExprPtr renameColumnsInScope(
    const core::ExprPtr& expr,
    const std::unordered_map<std::string, std::string>& mapping,
    const std::unordered_set<std::string>& lambdaArguments) {
  if (const auto* field = core::FieldAccessExpr::tryAsRootColumn(expr)) {
    if (lambdaArguments.contains(field->name())) {
      return expr;
    }
    auto it = mapping.find(field->name());
    if (it == mapping.end()) {
      return expr;
    }
    VELOX_CHECK(
        !lambdaArguments.contains(it->second),
        "Cannot rename a column to the name of a lambda argument: {} -> {}",
        it->first,
        it->second);
    return std::make_shared<core::FieldAccessExpr>(it->second, field->alias());
  }

  if (const auto* lambda = expr->as<core::LambdaExpr>()) {
    auto bodyArguments = lambdaArguments;
    bodyArguments.insert(
        lambda->arguments().begin(), lambda->arguments().end());
    return IExprRewriter::rewriteInputs(expr, [&](const core::ExprPtr& body) {
      return renameColumnsInScope(body, mapping, bodyArguments);
    });
  }

  return IExprRewriter::rewriteInputs(expr, [&](const core::ExprPtr& input) {
    return renameColumnsInScope(input, mapping, lambdaArguments);
  });
}

} // namespace

// static
core::ExprPtr IExprRewriter::renameColumns(
    const core::ExprPtr& expr,
    const std::unordered_map<std::string, std::string>& mapping) {
  return renameColumnsInScope(expr, mapping, {});
}

} // namespace facebook::axiom::logical_plan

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

#include <functional>
#include <string>
#include <unordered_map>

#include "velox/parse/Expressions.h"

namespace facebook::axiom::logical_plan {

/// Rewrites untyped expressions (velox::core::IExpr) before they are resolved.
class IExprRewriter {
 public:
  /// Returns 'expr' with 'rewrite' applied to each of its inputs, including
  /// those IExpr keeps outside inputs(): a lambda's body, an aggregate's
  /// FILTER and ORDER BY, and a window function's PARTITION BY keys, ORDER BY
  /// keys and frame bounds. Returns 'expr' itself when 'rewrite' changes no
  /// input.
  static velox::core::ExprPtr rewriteInputs(
      const velox::core::ExprPtr& expr,
      const std::function<velox::core::ExprPtr(const velox::core::ExprPtr&)>&
          rewrite);

  /// Returns 'expr' with each subexpression found in 'replacements' replaced.
  /// Calls 'onUnreplacedField', if set, with each field access that is not
  /// replaced and holds no replaced subexpression.
  static velox::core::ExprPtr replace(
      const velox::core::ExprPtr& expr,
      const velox::core::ExprMap<velox::core::ExprPtr>& replacements,
      const std::function<void(const velox::core::FieldAccessExpr&)>&
          onUnreplacedField);

  /// Returns 'expr' with every root column reference named in 'mapping'
  /// renamed to the name it maps to. Inside a lambda body, the lambda's
  /// arguments hide same-named entries of 'mapping'. Throws if a column would
  /// be renamed to the name of an argument of an enclosing lambda.
  static velox::core::ExprPtr renameColumns(
      const velox::core::ExprPtr& expr,
      const std::unordered_map<std::string, std::string>& mapping);
};

} // namespace facebook::axiom::logical_plan

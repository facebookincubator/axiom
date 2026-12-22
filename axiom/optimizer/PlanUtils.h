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

#include <folly/Range.h>
#include "axiom/logical_plan/Expr.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

/// Returns the sum of the sizes of 'exprs'.
template <typename V>
float byteSize(const V& exprs) {
  float size = 0;
  for (auto& expr : exprs) {
    size += expr->value().byteSize();
  }
  return size;
}

template <typename Target, typename V, typename Func>
Target transform(const V& set, Func func) {
  Target result;
  for (auto& elt : set) {
    result.push_back(func(elt));
  }
  return result;
}

/// Returns the integer value of 'variant'. The variant must be non-null and
/// hold an integer type. Throws otherwise.
int64_t integerValue(const velox::Variant* variant);

/// Returns true if 'expr' points to an instance of 'form'.
bool isSpecialForm(
    const logical_plan::ExprPtr& expr,
    logical_plan::SpecialForm form);

/// Returns true if 'expr' is a boolean literal with the given value.
inline bool isConstantBool(ExprCP expr, bool expected) {
  if (!expr->isLiteral()) {
    return false;
  }
  const auto& variant = expr->as<Literal>()->literal();
  return variant.kind() == velox::TypeKind::BOOLEAN && !variant.isNull() &&
      variant.value<bool>() == expected;
}

/// Returns true if 'expr' is a boolean literal with value true.
inline bool isConstantTrue(ExprCP expr) {
  return isConstantBool(expr, true);
}

/// Returns true if 'expr' is a boolean literal with value false.
inline bool isConstantFalse(ExprCP expr) {
  return isConstantBool(expr, false);
}

/// Returns true if `expr` is a NULL literal.
inline bool isConstantNull(ExprCP expr) {
  return expr->isLiteral() && expr->as<Literal>()->literal().isNull();
}

std::string orderByToString(
    const ExprVector& orderKeys,
    const OrderTypeVector& orderTypes);

} // namespace facebook::axiom::optimizer

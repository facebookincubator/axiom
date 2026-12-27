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

#include <vector>

#include "axiom/logical_plan/ExprApi.h"
#include "velox/parse/IExpr.h"

namespace facebook::axiom::logical_plan {

/// Collects the distinct aggregate calls of untyped expressions. With
/// IExprRewriter::replace, the expressions can then read the calls' results.
/// For example, over 'sum(a) * 2' and 'sum(a) / count(1)':
///
///   AggregateCalls calls;
///   calls.collect(first);   // sum(a)
///   calls.collect(second);  // count(1); sum(a) is collected already
///   calls.calls();          // [sum(a), count(1)]
///   IExprRewriter::replace(
///       second, {{sum(a), Col("m0")}, {count(1), Col("m1")}}, nullptr);
///                           // m0 / m1
class AggregateCalls {
 public:
  /// Adds the aggregate calls in 'expr' not collected before. Calls are equal
  /// if their DISTINCT, FILTER and ORDER BY are equal too. A window function is
  /// not an aggregate call; its inputs, keys and frame bounds are searched.
  /// When 'expr' itself is the last call collected, the call takes 'expr's
  /// alias. Fails if an aggregate call's arguments, FILTER or ORDER BY contain
  /// an aggregate call, such as 'sum(max(a))'.
  void collect(const ExprApi& expr);

  /// The calls collected, in the order first collected.
  const std::vector<ExprApi>& calls() const {
    return calls_;
  }

 private:
  std::vector<ExprApi> calls_;

  // The calls collected, for deduplication.
  velox::core::ExprSet seen_;
};

} // namespace facebook::axiom::logical_plan

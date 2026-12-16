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

#include <span>
#include <string_view>
#include <vector>

#include "axiom/optimizer/FunctionRegistry.h"

namespace facebook::axiom::functions::prestosql {

/// Combines approx_percentile calls that differ only in a percentile literal
/// into one call over an ARRAY of their percentiles. For example,
/// approx_percentile(x, 0.5) and approx_percentile(x, 0.9) become
/// approx_percentile(x, ARRAY[0.5, 0.9]), and their results are elements 1
/// and 2 of its result. Calls with a weight or an accuracy combine when the
/// weight and the accuracy match.
class ApproxPercentileCombiner {
 public:
  /// Returns the combined aggregates of 'aggregates', which call
  /// approx_percentile, as optimizer::FunctionRegistry::AggregateCombiner
  /// describes. 'elementAtName' names the function that reads an element of an
  /// array.
  static std::vector<optimizer::FunctionRegistry::CombinedAggregate> combine(
      std::span<const optimizer::AggregateCP> aggregates,
      std::string_view elementAtName,
      optimizer::ExprFactory& factory);
};

} // namespace facebook::axiom::functions::prestosql

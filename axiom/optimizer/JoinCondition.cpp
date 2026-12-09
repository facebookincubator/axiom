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

#include "axiom/optimizer/JoinCondition.h"

#include "axiom/optimizer/ExprFactory.h"

namespace facebook::axiom::optimizer {

namespace {

// Returns 'lhs' and 'rhs' in (left, right) order when each reads only one
// input and the two read different inputs, or nullopt otherwise.
std::optional<std::pair<ExprCP, ExprCP>> pairInputs(
    ExprCP lhs,
    ExprCP rhs,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns) {
  const auto& lhsColumns = lhs->columns();
  const auto& rhsColumns = rhs->columns();
  if (lhsColumns.empty() || rhsColumns.empty()) {
    return std::nullopt;
  }
  if (lhsColumns.isSubset(leftColumns) && rhsColumns.isSubset(rightColumns)) {
    return std::pair{lhs, rhs};
  }
  if (lhsColumns.isSubset(rightColumns) && rhsColumns.isSubset(leftColumns)) {
    return std::pair{rhs, lhs};
  }
  return std::nullopt;
}

} // namespace

JoinCondition::Split JoinCondition::splitEquiKeys(
    const ExprVector& conjuncts,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns,
    bool notDistinctFromKeys) {
  Split result;
  std::vector<std::pair<ExprCP, std::pair<ExprCP, ExprCP>>> notDistinctFrom;
  for (ExprCP conjunct : conjuncts) {
    // A key is evaluated once per row of its own input and reused for every
    // pair that row takes part in, so a nondeterministic conjunct stays a
    // condition, which is evaluated per pair.
    if (conjunct->containsNonDeterministic()) {
      result.residual.push_back(conjunct);
      continue;
    }
    if (const auto sides = ExprFactory::equality(conjunct)) {
      if (const auto keys = pairInputs(
              sides->first, sides->second, leftColumns, rightColumns)) {
        result.leftKeys.push_back(keys->first);
        result.rightKeys.push_back(keys->second);
        continue;
      }
    } else if (notDistinctFromKeys) {
      if (const auto sides = ExprFactory::notDistinctFrom(conjunct)) {
        if (const auto keys = pairInputs(
                sides->first, sides->second, leftColumns, rightColumns)) {
          notDistinctFrom.emplace_back(conjunct, *keys);
          continue;
        }
      }
    }
    result.residual.push_back(conjunct);
  }

  if (result.leftKeys.empty() && !notDistinctFrom.empty()) {
    for (const auto& [conjunct, keys] : notDistinctFrom) {
      result.leftKeys.push_back(keys.first);
      result.rightKeys.push_back(keys.second);
    }
    result.nullAsValue = true;
  } else {
    for (const auto& [conjunct, keys] : notDistinctFrom) {
      result.residual.push_back(conjunct);
    }
  }
  return result;
}

} // namespace facebook::axiom::optimizer

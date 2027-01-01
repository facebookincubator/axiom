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

#include "axiom/optimizer/OuterJoinReduction.h"
#include "axiom/optimizer/ExprSimplifier.h"
#include "axiom/optimizer/PlanUtils.h"

namespace facebook::axiom::optimizer {
namespace {

// True if `conjunct` is known to be false or NULL on a row where every column
// of `columns` is NULL, as on the rows an outer join pads with NULLs.
bool isNullRejecting(
    ExprCP conjunct,
    const PlanObjectSet& columns,
    ExprSimplifier& simplifier) {
  if (!conjunct->columns().hasIntersection(columns)) {
    return false;
  }
  if (!conjunct->containsNonDefaultNullBehavior()) {
    return true;
  }
  ExprCP simplified = simplifier.withNullColumns(conjunct, columns);
  return isConstantNull(simplified) || isConstantFalse(simplified);
}

// Returns whether a conjunct of `pending` is false or NULL on every row `join`
// matches, so that only the rows the join pads with NULLs pass. A matched row's
// key columns are non-NULL (see `Join::matchedKeyColumns`), and so are the
// columns whose NULLs the join's filter rejects, since every matched row passes
// it.
bool rejectsMatchedRows(
    const Join& join,
    const ExprVector& pending,
    ExprSimplifier& simplifier) {
  if (pending.empty()) {
    return false;
  }
  const PlanObjectSet pendingColumns = PlanObjectSet::columnsOf(pending);
  PlanObjectSet matched = join.matchedKeyColumns();
  for (ExprCP conjunct : join.filter()) {
    conjunct->columns().forEach([&](PlanObjectCP column) {
      if (pendingColumns.contains(column) &&
          isNullRejecting(
              conjunct, PlanObjectSet::single(column), simplifier)) {
        matched.add(column);
      }
    });
  }
  for (ExprCP conjunct : pending) {
    if (!conjunct->columns().hasIntersection(matched)) {
      continue;
    }
    ExprCP simplified = simplifier.simplify(conjunct, matched);
    if (isConstantNull(simplified) || isConstantFalse(simplified)) {
      return true;
    }
  }
  return false;
}

} // namespace

velox::core::JoinType OuterJoinReduction::reduce(
    const Join* join,
    const ExprVector& pending,
    const PlanObjectSet& nonNullColumns,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns,
    bool canDropLeft,
    bool canDropRight,
    ExprSimplifier& simplifier) {
  const auto anyRejects = [&](const PlanObjectSet& columns) {
    for (ExprCP conjunct : pending) {
      if (isNullRejecting(conjunct, columns, simplifier)) {
        return true;
      }
    }
    return columns.hasIntersection(nonNullColumns);
  };
  const auto outerOrAnti = [&](velox::core::JoinType outer,
                               velox::core::JoinType anti,
                               bool canDrop) {
    return canDrop && rejectsMatchedRows(*join, pending, simplifier) ? anti
                                                                     : outer;
  };
  const auto leftOrAnti = [&]() {
    return outerOrAnti(
        velox::core::JoinType::kLeft,
        velox::core::JoinType::kAnti,
        canDropRight);
  };
  const auto rightOrAnti = [&]() {
    return outerOrAnti(
        velox::core::JoinType::kRight,
        velox::core::JoinType::kRightAnti,
        canDropLeft);
  };
  switch (join->joinType()) {
    case velox::core::JoinType::kLeft:
      return anyRejects(rightColumns) ? velox::core::JoinType::kInner
                                      : leftOrAnti();
    case velox::core::JoinType::kRight:
      return anyRejects(leftColumns) ? velox::core::JoinType::kInner
                                     : rightOrAnti();
    case velox::core::JoinType::kFull: {
      // Rejecting one input's NULLs eliminates the other input's unmatched
      // rows. The referenced input remains row-preserving.
      const bool rejectsLeft = anyRejects(leftColumns);
      const bool rejectsRight = anyRejects(rightColumns);
      if (rejectsLeft && rejectsRight) {
        return velox::core::JoinType::kInner;
      }
      if (rejectsLeft) {
        return leftOrAnti();
      }
      if (rejectsRight) {
        return rightOrAnti();
      }
      // When only the matched rows fail, both sides' unmatched rows remain,
      // which no join type outputs on its own.
      return velox::core::JoinType::kFull;
    }
    case velox::core::JoinType::kInner:
    case velox::core::JoinType::kLeftSemiFilter:
    case velox::core::JoinType::kCountingLeftSemiFilter:
    case velox::core::JoinType::kLeftSemiProject:
    case velox::core::JoinType::kRightSemiFilter:
    case velox::core::JoinType::kRightSemiProject:
    case velox::core::JoinType::kRightAnti:
    case velox::core::JoinType::kAnti:
    case velox::core::JoinType::kCountingAnti:
      return join->joinType();
    case velox::core::JoinType::kNumJoinTypes:
      break;
  }
  VELOX_UNREACHABLE();
}

PlanSubstitutions OuterJoinReduction::outputSources(const Join* join) {
  PlanSubstitutions substitutions;
  for (size_t i = 0; i < join->outputColumns().size(); ++i) {
    if (join->outputColumns()[i] != join->sourceColumns()[i]) {
      substitutions.add(join->outputColumns()[i], join->sourceColumns()[i]);
    }
  }
  return substitutions;
}

PlanSubstitutions OuterJoinReduction::reducedOutputs(
    const Join* join,
    velox::core::JoinType joinType,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns,
    ExprFactory& exprs) {
  const bool anti = velox::core::isAntiJoin(joinType) ||
      velox::core::isRightAntiJoin(joinType);
  PlanSubstitutions substitutions;
  for (size_t i = 0; i < join->outputColumns().size(); ++i) {
    ColumnCP output = join->outputColumns()[i];
    ColumnCP source = join->sourceColumns()[i];
    const bool originallyPreserved = Join::preservesSource(
        join->joinType(), source, leftColumns, rightColumns);
    const bool nowPreserved =
        Join::preservesSource(joinType, source, leftColumns, rightColumns);
    if (anti && !nowPreserved) {
      // An anti join emits only the rows the outer join padded with NULLs.
      substitutions.add(output, exprs.makeNull(output->value().type));
    } else if (!originallyPreserved && nowPreserved && output != source) {
      substitutions.add(output, source);
    }
  }
  return substitutions;
}

} // namespace facebook::axiom::optimizer

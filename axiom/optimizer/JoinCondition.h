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

#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

/// Normalizes raw join-condition conjuncts into the Join IR's split
/// form. The invariant `Join` callers rely on: any deterministic
/// `eq(leftExpr, rightExpr)` conjunct whose sides partition cleanly into one
/// side each lives in `leftKeys` / `rightKeys`, never in `filter`. A
/// null-aware join is the exception: its keys are the IN equality, and its
/// filter keeps other equalities.
class JoinCondition {
 public:
  /// Output of `splitEquiKeys`: paired equi-keys plus the residual
  /// conjuncts that cannot be keys.
  struct Split {
    ExprVector leftKeys;
    ExprVector rightKeys;
    ExprVector residual;
    /// True when the keys come from `NOT (a IS DISTINCT FROM b)` conjuncts, so
    /// NULL keys match each other.
    bool nullAsValue{false};
  };

  /// Walks `conjuncts` (typically the flattened AND-conjuncts of a join
  /// condition). For each `eq(lhs, rhs)` whose `lhs` references only
  /// `leftColumns` and `rhs` only `rightColumns` (or vice versa, with
  /// the pair swapped to canonical left/right order), records it as a
  /// `(leftKey, rightKey)` pair. Anything not matching that pattern stays in
  /// `residual`, as does a nondeterministic equality: a key is evaluated once
  /// per row of its own input, a condition once per candidate pair.
  ///
  /// With 'notDistinctFromKeys', a `NOT (lhs IS DISTINCT FROM rhs)` conjunct
  /// that pairs the inputs the same way is a key too, with 'nullAsValue' set.
  /// `nullAsValue` applies to every key of a join, so such conjuncts are keys
  /// only when no equality is; otherwise they stay in `residual`.
  static Split splitEquiKeys(
      const ExprVector& conjuncts,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      bool notDistinctFromKeys);
};

} // namespace facebook::axiom::optimizer

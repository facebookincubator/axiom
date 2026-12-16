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

#include "axiom/optimizer/Builder.h"

namespace facebook::axiom::optimizer {

class ExprSimplifier;

/// Places predicates at the join boundary where their evaluation is valid.
///
/// For an inner join, a filter that reads one side moves to that input, while a
/// cross-side predicate becomes part of the join condition:
///
///   Filter(left.a > 0 AND left.x + right.x > 0)
///     InnerJoin                         InnerJoin(left.x + right.x > 0)
///       left                       ->     Filter(left.a > 0)
///       right                               left
///                                         right
///
/// A left join's own right-only condition can move to the right input because
/// the join still preserves every left row:
///
///   LeftJoin(right.a > 0)               LeftJoin
///     left                         ->     left
///     right                               Filter(right.a > 0)
///                                           right
///
/// Join keys are part of the join condition, so placement also decides which
/// key pairs the join keeps.
class JoinPredicatePlacement {
 public:
  /// Predicates and keys grouped by their evaluation boundary.
  struct Routed {
    /// Predicates evaluated by the left input.
    ExprVector leftInputPredicates;
    /// Predicates evaluated by the right input.
    ExprVector rightInputPredicates;
    /// Join keys evaluated by the left input.
    ExprVector leftKeys;
    /// Join keys evaluated by the right input.
    ExprVector rightKeys;
    /// Residual predicates evaluated while matching join rows.
    ExprVector joinPredicates;
    /// Predicates evaluated after the join produces its output.
    ExprVector aboveJoinPredicates;
    /// Whether NULL keys match each other.
    bool nullAsValue{false};
  };

  /// Safe propagation directions and whether every output row matched.
  struct FilterPropagation {
    /// A predicate guaranteed by the left input may restrict the right input.
    bool leftToRight{false};
    /// A predicate guaranteed by the right input may restrict the left input.
    bool rightToLeft{false};
    /// Every emitted row has a matching row from both inputs.
    bool emitsOnlyMatchedRows{false};
  };

  /// Routes predicates and the join's key pairs:
  /// - Extracts equi-keys from inner-join predicates.
  /// - Two keys of one input paired with the same key of the other imply an
  ///   equality between those two keys. The equality goes where a
  ///   join-condition predicate on that input would, and the key pair it makes
  ///   redundant is dropped.
  /// - A key that the predicates routed to its input fix to a constant turns
  ///   its pair into `otherKey = constant`, placed like a join-condition
  ///   predicate that reads the other input. `ON t.a = u.b` with `u.b = 1` on
  ///   the right input becomes `t.a = 1`. A pair with both keys constant keeps
  ///   their values as its keys. Skipped when `keepKeys` is set, and for joins
  ///   where NULL keys match and counting joins.
  ///
  /// `nullAware` is the join's, which can differ from `join`'s when a mark is
  /// fused into it.
  static Routed route(
      const Join* join,
      velox::core::JoinType joinType,
      bool nullAware,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      const ExprVector& pending,
      ExprVector leftInputPredicates,
      ExprVector rightInputPredicates,
      bool keepKeys,
      Builder& builder,
      ExprSimplifier& simplifier);

  /// Returns directions in which an input fact may restrict the other input.
  static FilterPropagation filterPropagation(
      velox::core::JoinType joinType,
      bool nullAware);

  /// Returns distinct cross-side column equality pairs from the join's keys,
  /// filter and `extraConjuncts`.
  static std::pair<ColumnVector, ColumnVector> equiColumnPairs(
      JoinCP join,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      const ExprVector& extraConjuncts);
};

} // namespace facebook::axiom::optimizer

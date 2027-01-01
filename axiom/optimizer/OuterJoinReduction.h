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

#include "axiom/optimizer/PlanSubstitutions.h"

namespace facebook::axiom::optimizer {

class ExprSimplifier;

/// Derives an effective join type and output identities from the predicates
/// above an outer join. A predicate that rejects the rows the join pads with
/// NULLs makes the join inner, and one that no matched row passes leaves only
/// the padded rows, which an anti join produces.
///
/// A filter that rejects the right side's padded NULLs turns a left join into
/// an inner join. The right output can then use its source column directly:
///
///   Filter(rightOutput > 0)             Filter(right.b > 0)
///     LeftJoin                            InnerJoin
///       output: left.a, rightOutput  ->     output: left.a, right.b
///       source: left.a, right.b             left
///       left                                right
///       right
///
/// A filter that no matched row passes turns it into an anti join, and the
/// right output reads NULL:
///
///   Filter(rightOutput IS NULL)         Project(left.a, NULL)
///     LeftJoin(left.a = right.b)  ->      AntiJoin(left.a = right.b)
class OuterJoinReduction {
 public:
  /// Returns the effective join type of `join` under the conjuncts `pending`
  /// above it. `nonNullColumns` are the columns the plan above proves non-NULL.
  ///   - Inner, when a conjunct or `nonNullColumns` rejects the NULLs an outer
  ///     join pads a side with: `simplifier` folds the conjunct to false or
  ///     NULL with that side's columns NULL.
  ///   - Left, when a full join's conjuncts reject the left side's NULLs, and
  ///     right for the right side's.
  ///   - Anti or right anti, when a conjunct folds to false or NULL on every
  ///     row a left or right join matches: `u.x IS NULL` over
  ///     `t LEFT JOIN u ON t.a = u.x`. A matched row's equi-key columns are
  ///     non-NULL, and so are the columns whose NULLs the join's filter
  ///     rejects. A full join that a conjunct reduces to a left or right join
  ///     reduces further the same way. An anti join that would drop the left
  ///     input needs `canDropLeft`, and one that would drop the right input
  ///     needs `canDropRight`.
  static velox::core::JoinType reduce(
      const Join* join,
      const ExprVector& pending,
      const PlanObjectSet& nonNullColumns,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      bool canDropLeft,
      bool canDropRight,
      ExprSimplifier& simplifier);

  /// Maps fresh join outputs to the input columns that supply them.
  static PlanSubstitutions outputSources(const Join* join);

  /// Returns the replacements of `join`'s outputs under `joinType`: an output
  /// of a side the join now preserves reads its source column, and an output of
  /// the side an anti join drops reads NULL.
  static PlanSubstitutions reducedOutputs(
      const Join* join,
      velox::core::JoinType joinType,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      ExprFactory& exprs);
};

} // namespace facebook::axiom::optimizer

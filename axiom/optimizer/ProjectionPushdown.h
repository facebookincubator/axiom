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

#include "axiom/common/Enums.h"
#include "axiom/optimizer/PlanSubstitutions.h"
#include "axiom/optimizer/PrecomputeProjections.h"

namespace facebook::axiom::optimizer {

/// Decides which parts of expressions can be computed in a lower node, nearer
/// the columns they read. Two callers need that decision in different forms.
///
/// The pushdown pass carries each part down before computing it. In
///
///   SELECT m['k'] + 1, r
///   FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)
///
/// `m['k'] + 1` reads only columns the Window passes through, so it can move
/// below the Window. It may keep moving through the nodes below before it is
/// computed, so the pass asks only which parts may move, and places them
/// itself:
///
///   auto [parts, keptColumns] =
///       ProjectionPushdown::find(exprs, columns, builder, widthRule);
///
/// Join planning computes each part at the join's input. In
///
///   SELECT ... FROM big, small WHERE big.threshold < length(small.name)
///
/// `length(name)` reads only `small`, so join planning computes it in a
/// Project over `small`, once per row instead of once per pair, and the filter
/// reads the new column. `rewrite` computes the parts in the inputs'
/// projections:
///
///   auto [rewritten, moved] =
///       ProjectionPushdown::rewrite(exprs, inputs, builder, widthRule);
///
/// A part moves only if its result is not too wide. Between where a part is
/// computed and where it is read, the plan carries its result in place of the
/// columns it reads: through a Window's buffer in the pushdown pass, or through
/// the exchange and hash table below a join. `sequence(1, n)` turns one BIGINT
/// into an array, so moving it would carry more data. `widthRule` says which
/// results may move. Join planning accepts somewhat wider results when moving
/// saves evaluations; the pushdown pass does not, because there moving saves
/// only data.
///
/// A projection or aggregation over a join evaluates its expressions once per
/// output row. Join planning computes a part reading only one relation of the
/// join at that relation when the relation has fewer rows than the join:
///
///   SELECT t.a + array_max(arr) FROM t, (SELECT array_agg(b) AS arr FROM u)
///
///   Project t.a + array_max(arr)       Project t.a + __p
///     Join[INNER]                 ->     Join[INNER]
///       Scan t                             Scan t
///       Aggregate arr                      Project __p := array_max(arr)
///                                            Aggregate arr
///
/// This moves an expression across an operator, so it is bound by the rules in
/// docs/ExpressionEvaluation.md: only a deterministic expression may move, an
/// argument a special form may skip never does, and what moves gives up the
/// error masking the filter gave it.
///
/// Within those rules, a subexpression moves when it reads at least one column
/// and every column it reads comes from one input. The highest such node moves
/// as a whole, since the walk does not descend into it, and the walk stops at
/// the branches of `if`, `switch` and `coalesce` and at anything inside a `try`
/// -- though each of these still moves as a unit when one input supplies all
/// of its columns.
class ProjectionPushdown {
 public:
  /// Which parts may move, by how wide their result is compared with what
  /// they read. A moved part's result travels through every node between its
  /// input and its consumer in place of what it reads.
  enum class WidthRule {
    /// Any part moves. A join filter evaluates once per pair of rows, so a part
    /// that reads one side saves evaluations when that side computes it once
    /// per row, however wide its result. A wider result on the build side
    /// costs hash table memory.
    /// TODO: Bound the width of a part the build side computes.
    kAny,

    /// A part moves when its result is a fixed-width primitive, or no more
    /// nested than a complex column it reads. Depth does not bound size, so a
    /// result may be wider than its inputs; a move that saves evaluations,
    /// such as into a join's smaller relation, accepts that.
    kNoMoreNested,

    /// A part moves when its result is a fixed-width primitive, or a subfield
    /// of a column (see `Expr::subfieldOf`). Neither is wider than what it
    /// reads, so a move that saves nothing else never carries more data.
    kNoWider,
  };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(WidthRule);

  /// An input that computes the parts of the expressions that read only its
  /// columns.
  struct Input {
    /// Takes the moved parts, and the columns the rewritten expressions read
    /// from this input, into the projection over the input. Not null.
    PrecomputeProjections* precompute;
    /// The input's output columns.
    const PlanObjectSet* columns;
  };

  /// What `rewrite` returns.
  struct Rewritten {
    /// The expressions with each moved part replaced by its column.
    ExprVector exprs;
    /// Maps each moved part to the column it became.
    PlanSubstitutions moved;
  };

  /// Computes each part of 'exprs' that reads only one input's columns, and
  /// that 'widthRule' admits, in that input's projection, and returns 'exprs'
  /// reading the columns those parts became. Every input column the result
  /// still reads is added to its input's projection, so the caller need not
  /// keep those columns alive separately. 'inputs' are disjoint in their
  /// columns. A column no input produces stays as it is.
  static Rewritten rewrite(
      const ExprVector& exprs,
      const std::vector<Input>& inputs,
      Builder& builder,
      WidthRule widthRule);

  /// What `find` returns.
  struct Found {
    /// The maximal subexpressions that read only the given columns and may
    /// move under the rules above, in the order found.
    ExprVector parts;
    /// The columns the expressions read outside 'parts'.
    PlanObjectSet keptColumns;
  };

  /// Finds the parts of 'exprs' that read only 'columns' and that 'widthRule'
  /// admits, without computing them.
  static Found find(
      const ExprVector& exprs,
      const PlanObjectSet& columns,
      Builder& builder,
      WidthRule widthRule);
};

} // namespace facebook::axiom::optimizer

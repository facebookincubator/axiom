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
#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/PlanSubstitutions.h"

namespace facebook::axiom::optimizer {

class ExprSimplifier;

/// Per-consumer builder that lifts compound sub-expressions into a Project
/// inserted between the consumer and its existing input.
class PrecomputeProjections {
 public:
  /// Inlines an input `Project` into 'exprs' when it is deterministic. A
  /// non-deterministic input is inlined only when 'exprs' read each output at
  /// most once. Leaves 'input' and 'exprs' unchanged otherwise.
  ///
  /// TODO: Still inline the deterministic outputs when only some are
  /// non-deterministic by isolating the latter in a separate `Project`.
  static void
  inlineInputProject(NodeCP& input, ExprVector& exprs, Builder& builder);

  /// Returns a `Project` computing 'exprs' as 'outColumns' over 'input' after
  /// inlining a safe input `Project` and simplifying the resulting expressions.
  /// Returns a `Values` instead when every expression is a column of an input
  /// `Values`.
  static NodeCP makeProject(
      NodeCP input,
      ExprVector exprs,
      ColumnVector outColumns,
      Builder& builder,
      ExprSimplifier& simplifier);

  /// Computes any key in 'keys' that is not already a column, returning
  /// 'input' wrapped in a `Project` that adds those columns alongside its own,
  /// and 'keys' with each such key replaced by its column. An `Exchange`
  /// requires column keys; materializing before the shuffle is placed lets the
  /// consumer above read the same column instead of computing the value a
  /// second time. Returns 'input' and 'keys' unchanged when every key is
  /// already a column.
  ///
  /// 'aliases' names the materialized columns positionally; a null entry, or an
  /// empty vector, mints a fresh name. A caller whose node already publishes
  /// the key under a column of its own -- an `Aggregation` grouping key, which
  /// its `outputColumns` names -- must pass that column, since consumers
  /// reference the key by it.
  static std::pair<NodeCP, ExprVector> materializeKeys(
      NodeCP input,
      const ExprVector& keys,
      Builder& builder,
      ExprSimplifier& simplifier,
      const ColumnVector& aliases = {});

  // When `projectAllInputs` is true (the default, for pass-through consumers
  // like Window/Sort/TopN), the project preserves every input column
  // alongside the lifted ones. When false (for narrowing consumers like
  // Aggregate/Unnest/Join), the project outputs only the columns passed to
  // `toColumn` — so an input column kept solely to feed a lifted expression is
  // dropped instead of passed through. The caller must `toColumn` every column
  // the consumer reads.
  PrecomputeProjections(
      NodeCP input,
      Builder& builder,
      ExprSimplifier& simplifier,
      bool projectAllInputs = true);

  // Returns the ExprCP that the consumer should reference in place of
  // 'expr'. Pass-throughs:
  //   - 'expr' is a Column and 'alias' is null or has the same output name:
  //     returned unchanged. Without `projectAllInputs` and with 'alias' null,
  //     it is returned as the alias an earlier call projected it under.
  //   - 'expr' is a Literal and 'allowConstant' is true: returned unchanged.
  // Otherwise lifts 'expr' into a projected column. If 'alias' is
  // non-null, that exact Column is used as the projection's output;
  // otherwise a fresh `__pXX` column is synthesized.
  ExprCP
  toColumn(ExprCP expr, ColumnCP alias = nullptr, bool allowConstant = false);

  // Returns 'exprs' with each one replaced as `toColumn` replaces it, with no
  // alias.
  ExprVector toColumns(const ExprVector& exprs, bool allowConstant);

  // Returns the input unchanged if no projections were added, otherwise the
  // input wrapped in a fresh `Project`. With `projectAllInputs` the project
  // adds the lifted columns alongside all input columns; without it the
  // project outputs only the columns passed to `toColumn`.
  NodeCP node() &&;

  /// Like `node()`, but also adds the project when nothing was lifted, if the
  /// columns passed to `toColumn` are fewer than the input's.
  NodeCP narrowedNode() &&;

  // Returns a substitution from each deterministic expression read from a
  // column -- one projected here or one the input already computes -- to that
  // column, so a consumer above reads the column instead of computing the
  // expression again.
  PlanSubstitutions computedColumns() const;

 private:
  void addToProject(ExprCP expr, ColumnCP column);

  // Projects 'expr' under 'alias', which later calls for 'expr' then return,
  // even when an earlier call projected 'expr' under another column. An
  // expression the input computes is read from the input's column. Projecting
  // the same value under 'alias' again adds nothing.
  ColumnCP projectAs(ExprCP expr, ColumnCP alias);

  NodeCP input_;
  Builder& builder_;
  ExprSimplifier& simplifier_;
  const bool projectAllInputs_;
  ColumnVector outColumns_;
  ExprVector outExprs_;
  folly::F14FastMap<ExprCP, ColumnCP> seen_;
  bool needsProject_{false};
};

} // namespace facebook::axiom::optimizer

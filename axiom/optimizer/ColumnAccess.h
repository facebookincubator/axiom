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

#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/PathSet.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

/// Records which parts of each column a query reads. A scan asks its connector
/// for those parts alone, and a constructed row keeps only the fields its
/// readers take.
///
/// `PushdownAndPrunePass` fills one of these as it descends and reads it at
/// each Scan:
///
///   NodeCP rewrite(NodeCP node, PushdownContext& context) override {
///     access_.add(*node);
///     return NodeRewriter::rewrite(node, context);
///   }
///
///   // In rewriteProject, once the pass knows which projections it keeps:
///   access_.addProducing(survivingExprs[i], survivingOutputs[i]);
///
///   // At the Scan, negotiating with the connector:
///   toSubfields(column->name(), access_.subfieldsOf(column), ...);
///
/// An expression is decomposed into a column and a path through:
///  - Struct dereferences and subscripts. `m[1].x` reads `[1].x` of `m`.
///    `m[k].x`, with a key computed at run time, reads `[*].x`.
///  - Functions that declare a `FunctionMetadata::MapOperator`, which pass
///    map keys through. `transform_values(m, f)[1]` reads `[1]` of `m`.
///  - A CAST between maps whose key types are equal or both integers, or
///    between arrays. `CAST(m AS MAP(INTEGER, DOUBLE))[1]` reads `[1]` of `m`.
///    This assumes a cast to a narrower integer fails on overflow, as ANSI SQL
///    requires, so only key 1 casts to 1.
///  - `x IS NULL` reads only whether `x` is null. Reading any part of `x`
///    tells that, so the check reads `x` whole only when nothing else reads
///    part of it. `m[1] IS NOT NULL` with `m[1].a` reads `[1].a` of `m`.
///
/// Anything else reads the whole of every column it reaches, which is always
/// safe. An unrecognized call gives up only its own result: its arguments are
/// still decomposed, so `f(m[1].x)` still reads one key and one field.
///
/// Absence of a column is not "reads nothing" — a column never passed to
/// `add` has no entry, and `subfieldsOf` reports the whole column for it.
///
/// A node that produces a column from another composes its consumers' paths
/// onto the source column. A projection and a union leg compose through their
/// expressions. A join, a vector search, a walk, a single-row check and a read
/// of a recursive loop's state compose each output that copies a source column.
/// Without this, the source would keep only its other readers' paths. A walk's
/// hop array is the exception: it reads its source whole.
///
/// The pass that plans a recursive loop composes the loop's state onto its
/// anchor. A step output that does not pass a state column through at its own
/// position is read whole. `addSubtree` never meets a loop, because a loop
/// cannot sit inside another loop's step or convergence.
///
/// The caller must hold to all of:
///  - `add(const Node&)` runs on each node from the root down, so a node
///    producing a column is reached after the consumers whose paths it
///    extends.
///  - The expressions a pass may prune — a Project's, an Aggregate's — are
///    recorded by that pass from what it keeps, not by `add(const Node&)`.
///  - A subtree the descent has yet to reach, but whose reads a Scan above it
///    will serve, is recorded first with `addSubtree`.
class ColumnAccess {
 public:
  /// Records the paths 'expr' reads.
  void add(ExprCP expr);

  /// Records the paths 'expr' reads, given that its result is itself read
  /// through 'resultColumn'. Composes across a projection: an output column
  /// read as `[1]`, produced by `m[200800]`, reads `[200800][1]` of `m`.
  void addProducing(ExprCP expr, ColumnCP resultColumn);

  /// Records the paths each of 'exprs' reads.
  void addAll(const ExprVector& exprs);

  /// Records the paths every expression 'node' evaluates reads. Call on each
  /// node from the root down, so that a node producing a column is reached
  /// after the consumers whose paths it extends. The pass records the
  /// expressions it may prune -- a Project's and an Aggregate's -- itself,
  /// from what survives.
  void add(const Node& node);

  /// Records 'node' and everything below it, including the expressions a
  /// Project or an Aggregate holds. For a subtree read by a node the pass has
  /// yet to reach: recording every expression is wider than the pass would
  /// choose, which is the safe direction.
  void addSubtree(const Node& node);

  /// The paths read from 'column', in the form a connector takes. A connector
  /// addresses struct fields by name, so a path ends before its first field
  /// read by position, together with any every-entry steps just before it. A
  /// path covered by another is dropped (best effort). A null check becomes a
  /// read of the value it checks, unless another path reads part of that
  /// value. Empty means the whole column is read, which is also what an
  /// unrecorded column reports.
  PathSet subfieldsOf(ColumnCP column) const;

  /// The paths recorded on 'column', as recorded. Returns nothing for an
  /// unrecorded column, which is read whole. A whole read records the empty
  /// path, so a returned set is never empty. A null check is returned as a path
  /// ending in a kIsNull step.
  std::optional<PathSet> recordedPaths(ColumnCP column) const;

  /// Groups 'paths', read from a row of 'rowType', by the field each starts
  /// with. Each field index maps to the paths read below that field. Returns
  /// nothing if a path reads the whole row, that is, it has no steps or starts
  /// with a step that is not a field. A null check of the row counts as a
  /// whole read.
  static std::optional<folly::F14FastMap<int32_t, PathSet>> pathsByField(
      const PathSet& paths,
      const velox::RowType& rowType);

 private:
  // Records the paths reaching 'expr', where 'steps' holds the path from the
  // reader down to it, outermost first, and 'tail' holds the paths its reader
  // takes from the result. An empty 'tail' means the result is read whole.
  void addSteps(ExprCP expr, std::vector<Step>& steps, const PathSet& tail);

  // Records the path reaching 'column', which is 'steps' reversed, extended by
  // each path in 'tail'.
  void addColumn(
      ColumnCP column,
      const std::vector<Step>& steps,
      const PathSet& tail);

  // Walks the argument of 'call' that supplies the field being read. Returns
  // false if no field of the constructed row is read, leaving 'steps'
  // unchanged.
  bool addRowConstructor(
      const Call* call,
      std::vector<Step>& steps,
      const PathSet& tail);

  // Walks the operand of 'call' with the step it contributes appended to
  // 'steps'. Returns false if 'call' is not a subscript or field dereference,
  // leaving 'steps' unchanged.
  bool
  addPathStep(const Call* call, std::vector<Step>& steps, const PathSet& tail);

  // Records, for each map argument of 'call', only the keys read from its
  // result, by the rule of its FunctionMetadata::MapOperator:
  //  - kFilter: a read at a key reads that key, with the path below it unless
  //    the filter reads values. A whole read reads the keys 'filterArg' bounds
  //    the filter to when they are a finite set of constants, else every key.
  //  - kUnion: a read at a key reads that key of each map, with the path
  //    below it.
  //  - kProject, kJoin: a read at a key reads that key of each map, whole.
  // Every other argument is read whole. Returns false if 'call' declares no
  // MapOperator.
  bool addMapOperator(
      const Call* call,
      const std::vector<Step>& steps,
      const PathSet& tail);

  // Records the paths a CAST reads from its input, for a cast between maps
  // whose key types are equal or both integers, or between arrays. A read at a
  // key or index reads the same key or index of the input, with the path below
  // it when the value types are equal. A null check of the result checks the
  // input. Returns false for any other cast. TRY_CAST is one: a failure on one
  // key nulls the whole result.
  bool addCast(
      const Call* call,
      const std::vector<Step>& steps,
      const PathSet& tail);

  // Records that 'call' reads each of its inputs in full, decomposing the
  // inputs themselves so a path inside one still prunes.
  void addCallInputs(const Call* call);

  // Records that every column 'expr' reads is read whole.
  void addWhole(ExprCP expr);

  // Paths read from each column, before reduction. A column absent here is
  // read whole.
  folly::F14FastMap<ColumnCP, PathSet> byColumn_;

  // Calls whose inputs have been added; see `addCallInputs`.
  folly::F14FastSet<const Call*> callInputsAdded_;

  // Each call with a MapOperator, paired with a path of its result already
  // walked; see `addMapOperator`.
  folly::F14FastSet<std::pair<const Call*, PathCP>> mapOperatorPathsAdded_;
};

} // namespace facebook::axiom::optimizer

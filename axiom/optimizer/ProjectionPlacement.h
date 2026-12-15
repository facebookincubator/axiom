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

#include <optional>
#include <vector>

#include <folly/container/F14Map.h>

#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/Node.h"

namespace facebook::axiom::optimizer {

/// Decides where the pushdown pass computes the expressions a node evaluates
/// once on each row of one of its inputs, such as a Project's expressions or
/// a Window function's arguments. In
///
///   SELECT m['k'] + 1, r
///   FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)
///
/// the Window stores every column it receives, including the map m.
/// Computing m['k'] + 1 below the Window makes it store a BIGINT instead.
/// `ProjectionPushdown` finds which parts of an expression may move below a
/// node. This class decides which node each part is computed below. See
/// docs/ProjectionPlacement.md.
///
/// The pass walks the plan from the root down. At each node, before rewriting
/// it, the pass calls:
///
///   Placement placed = placement.place(node, passThrough, context);
///   // Rewrite 'node'. Its inputs receive what moved below it.
///   // Compute 'placed.stopping' in a Project directly above 'node'.
///
/// 'passThrough' describes the node. It says which columns an expression may
/// read and still move below the node, and whether the node holds those
/// columns. A Window holds them; a Project streams them.
///
/// An expression travels down as a candidate, starting at the node that
/// evaluates it. At each node it reaches:
/// - If it reads a column the node does not pass through, it stops there. A
///   minted candidate is computed directly above the node. Any other candidate
///   stays with its consumer. Parts of a stopping candidate that read only
///   passed-through columns still move below, as candidates of their own.
/// - Otherwise it moves below the node. If the node holds its columns and the
///   move lets the node drop a wide column, the candidate is minted: it gets
///   a column, and the node holds that column in place of the wide one.
///
/// A node with several inputs, a UnionAll, sends a candidate into each input,
/// with its outputs replaced by that input's columns. A column belongs to one
/// input, so the UnionAll produces the column its consumers read: the column
/// of a candidate minted above it, or a new one when an input minted the
/// expression. Each input feeds that column with what it computed, or
/// computes the expression in a Project of its own. Such a column counts as
/// minted.
///
/// Invariants:
/// - Each node records an expression that moves below it once, for its
///   rewrite to read back.
/// - In each input, an expression is at most one candidate, with at most one
///   column. Below the node where it was minted, it is never a candidate
///   again.
/// - Every node between where a minted column is produced and its consumer
///   outputs that column.
/// - What a node asks its input to output includes every column read through
///   that edge: by the consumers above, by the candidates that stop at the
///   node, and by the node itself.
class ProjectionPlacement {
 public:
  ProjectionPlacement(Builder& builder, ExprFactory& exprs)
      : builder_{builder}, exprs_{exprs} {}

  /// References into the pass's context for the rewrite of one node, which
  /// `place` reads and updates.
  struct RewriteContext {
    /// The columns the rewrite reads from the node's input, including those
    /// the pending conjuncts read.
    PlanObjectSet& required;
    /// The columns the consumers above the node read, not counting the
    /// pending conjuncts.
    PlanObjectSet& requiredAbove;
    /// The filter conjuncts collected above the node, still to be placed.
    ExprVector& pending;

    /// Removes 'removed' from, then adds 'added' to, both 'required' and
    /// 'requiredAbove'.
    void require(const PlanObjectSet& removed, const PlanObjectSet& added)
        const;
  };

  /// An expression a consumer above evaluates once per row, on its way down to
  /// where it is computed.
  struct Candidate {
    /// The expression as the consumer above reads it, and as the
    /// substitution that returns its column is keyed.
    ExprCP original;
    /// The expression to compute, with the parts minted below replaced by
    /// their columns.
    ExprCP expr;
    /// The column the candidate was minted as; null while it is unminted.
    ColumnCP column{nullptr};
  };

  /// What `place` decided at a node.
  struct Placement {
    /// The minted candidates that stop at the node.
    std::vector<Candidate> stopping;
    /// Columns nothing above the node reads anymore: only candidates minted at
    /// it read them.
    PlanObjectSet dropped;
    /// Columns that come up through the node for the consumers above it.
    PlanObjectSet exposed;
    /// Columns minted at the node.
    PlanObjectSet minted;
    /// The expressions that moved below the node unminted for the consumers
    /// above it, as they read them. What each reads once rewritten below the
    /// node comes up through it. Two kinds of expression are not listed:
    /// - a part of a minted candidate that stops at the node, which the Project
    ///   directly above the node reads;
    /// - an expression minted above a node with several inputs, which comes up
    ///   as its column.
    ExprVector movedForConsumers;
  };

  /// What a node passes through from its inputs: the columns an expression
  /// may read and still move below the node, whether the node holds them, the
  /// pending conjuncts that stop at it, and how the node computes the columns
  /// from its inputs when it does.
  struct PassThrough {
    /// The columns an expression may read and still move below the node:
    /// - For most nodes, the columns the node passes through unchanged from
    ///   its one input.
    /// - For a Project, its deterministic outputs.
    /// - For a UnionAll, its outputs.
    PlanObjectSet columns;
    /// True when the node holds 'columns', so a narrowing candidate is minted
    /// there. Only a node with one input holds its columns.
    bool holds{false};
    /// The pending conjuncts that stay above the node.
    ExprVector stoppedConjuncts;
    /// For a node that computes or renames its outputs, those outputs; see
    /// 'inputExprs'. 'columns' are these outputs, or for a Project those of
    /// them that are deterministic. Empty for a node that passes 'columns'
    /// through unchanged.
    ColumnVector outputs;
    /// For each input, the expressions that compute 'outputs' over that input,
    /// positionally aligned with them. An expression over 'columns' moves into
    /// each input with 'outputs' replaced by that input's expressions:
    /// - A Project computes its outputs from its one input.
    /// - A UnionAll feeds each output from one column of each leg.
    std::vector<ExprVector> inputExprs;
  };

  /// Places the candidates that arrived at 'node'. 'passThrough' describes the
  /// node, or is nullopt when nothing moves below it. Splits the candidates by
  /// whether they move below 'node', mints at a node that holds its columns,
  /// hands what moves below it, with 'node's own candidates, to its inputs,
  /// and updates 'context' for 'node's rewrite.
  Placement place(
      NodeCP node,
      const std::optional<PassThrough>& passThrough,
      RewriteContext context);

  /// Hands the candidates that arrived at 'filter' to its input: a Filter
  /// dissolves into the pending conjuncts, so what reaches it reaches its
  /// input. 'required' is what the filter's parent reads.
  void forwardToInput(NodeCP filter, const PlanObjectSet& required);

  /// What moved below a node, for a rewrite that chooses the node's outputs to
  /// read back. The node outputs what is read above it, and for each moved
  /// expression what it reads once the node's input is rewritten; a UnionAll
  /// outputs the column it produces for the expression instead.
  struct MovedBelow {
    /// An expression that moved below the node.
    struct Expression {
      /// The expression as the node above reads it.
      ExprCP above;
      /// The expression as it reads each input of the node, in input order.
      ExprVector below;
      /// The column the expression was minted as above the node, or null.
      ColumnCP column{nullptr};
    };

    /// Each expression that moved below the node.
    std::vector<Expression> expressions;
    /// The node's outputs read other than through such an expression.
    PlanObjectSet readAbove;
  };

  /// Returns what moved below 'node', for its rewrite to choose its outputs, or
  /// nullopt when nothing did.
  std::optional<MovedBelow> takeMovedBelow(NodeCP node);

  /// Creates a column for 'expr', which a node with several inputs produces
  /// from what each input computes, and records it among 'minted()'.
  ColumnCP newMintedColumn(ExprCP expr);

  /// The columns minted so far: each computed below a node for a candidate,
  /// or produced by a node with several inputs from what its inputs compute.
  const PlanObjectSet& minted() const {
    return mintedColumns_;
  }

 private:
  // What arrives at a node from its parent.
  struct Arriving {
    std::vector<Candidate> candidates;
    // Columns read through this edge by something other than a candidate.
    PlanObjectSet directReads;
  };

  // Takes what arrived at 'node' from its parent. When nothing arrived, what
  // it reads is 'required'.
  Arriving take(NodeCP node, const PlanObjectSet& required);

  // Hands each of 'node's inputs its candidates and the columns read through
  // it other than by a candidate: 'ownCandidates', each with the input whose
  // rows it is evaluated on, 'movingBelow[i]' to input i, and 'readAbove' and
  // 'ownReads' to the input that outputs them.
  void handOffToInputs(
      NodeCP node,
      const PlanObjectSet& readAbove,
      const std::vector<std::pair<ExprCP, size_t>>& ownCandidates,
      const PlanObjectSet& ownReads,
      std::vector<std::vector<Candidate>> movingBelow);

  Builder& builder_;
  ExprFactory& exprs_;
  // What arrives at each input from its parent's rewrite, keyed by the input.
  // Each node's rewrite builds its input's context afresh, so candidates
  // travel here instead.
  folly::F14FastMap<NodeCP, Arriving> arriving_;
  // What moved below each node whose rewrite has not taken it yet.
  folly::F14FastMap<NodeCP, MovedBelow> movedBelow_;
  PlanObjectSet mintedColumns_;
};

} // namespace facebook::axiom::optimizer

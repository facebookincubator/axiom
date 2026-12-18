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

#include <vector>

#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/DPhyp.h"
#include "axiom/optimizer/JoinHypergraph.h"
#include "axiom/optimizer/Node.h"

namespace facebook::axiom::optimizer {

class ExprSimplifier;

/// Translates the `MemoOp` tree DPhyp produced back into an IR `Join` tree by
/// walking bottom-up: each `LeafOp` resolves to the relation's IR node; each
/// `JoinOp` constructs a Join from the edge's keys/filter and the chosen child
/// plans.
///
/// Intermediate Joins carry the lossless union of their children's
/// columns. The root Join carries exactly `rootOutputColumns` so
/// upstream consumers see the same schema the original cluster root
/// exposed, regardless of how the chosen tree shape rearranges
/// relations underneath.
///
/// A `Factory` supplied by the caller builds the joins and the partial
/// aggregations that deduplicate an existence side (see
/// `Join::existenceSide`) below its exchange.
class JoinTreeEmitter {
 public:
  /// Builds the joins and partial aggregations of the emitted tree, adding
  /// physical distribution.
  class Factory {
   public:
    virtual ~Factory() = default;

    /// Constructs a join within a connected component. May add physical
    /// distribution while constructing the node.
    virtual NodeCP makeJoin(Join::Key join) = 0;

    /// Constructs a join that combines two connected components.
    virtual NodeCP makeCrossJoin(Join::Key join) = 0;

    /// Returns a partial aggregation over all columns of `input`, or `input`
    /// itself when the aggregation would not reduce its rows. Called for an
    /// existence side that crosses an exchange, below the exchange.
    virtual NodeCP makePartialAggregation(NodeCP input) = 0;
  };

  /// Creates an emitter. `graph` supplies each memo op's relation and edge,
  /// `builder` hash-conses the emitted nodes, and `simplifier` simplifies the
  /// expressions they compute. `numWorkers` coarsens the bucketing of a
  /// relation the plan reads grouped (see `GroupedRead`). `oneDriverPerTask`
  /// says whether each task runs one driver, which every exchange the tree
  /// adds states (see `Exchange::placementAfter`). `factory` builds the joins
  /// and partial aggregations.
  JoinTreeEmitter(
      const JoinHypergraph& graph,
      Builder& builder,
      ExprSimplifier& simplifier,
      int32_t numWorkers,
      bool oneDriverPerTask,
      Factory& factory)
      : graph_{graph},
        builder_{builder},
        simplifier_{simplifier},
        numWorkers_{numWorkers},
        oneDriverPerTask_{oneDriverPerTask},
        factory_{factory} {}

  /// Emits the tree-IR for the join tree DPhyp chose, rooted at the memo
  /// entry `root`. `rootOutputColumns` are the columns the result must expose
  /// (see class comment).
  NodeCP emit(MemoOpCP root, const ColumnVector& rootOutputColumns);

  /// Emits a cross-product combine of independently planned connected
  /// components. Each component subtree is emitted, then the components
  /// are folded left-deep into keyless inner `Join` nodes (Velox lowers
  /// these to NestedLoopJoin), each joining the result so far as its
  /// build. The fold order is a fixed heuristic:
  /// - The components that may have more than one row fold in descending
  ///   estimated cardinality.
  /// - The components of at most one row first fold into one row, in the
  ///   order of `componentRoots`. That row joins as soon as a pending
  ///   cross-component filter conjunct connects it to the rows so far, and
  ///   last otherwise.
  /// Each conjunct is placed at the lowest fold whose cover satisfies it.
  /// The root carries `rootOutputColumns`. Requires at least two components.
  /// With `numWorkers > 1`, each cross-product build is replicated to the tasks
  /// of its probe, unless it already is. `Factory::makeJoin` constructs the
  /// joins within each component and `Factory::makeCrossJoin` the joins that
  /// combine components.
  NodeCP emitComponents(
      const std::vector<MemoOpCP>& componentRoots,
      const ColumnVector& rootOutputColumns);

 private:
  const JoinHypergraph& graph_;
  Builder& builder_;
  ExprSimplifier& simplifier_;
  const int32_t numWorkers_;
  const bool oneDriverPerTask_;
  Factory& factory_;
};

} // namespace facebook::axiom::optimizer

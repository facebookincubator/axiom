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

#include <cstdint>
#include <vector>

#include "axiom/common/Enums.h"
#include "axiom/optimizer/Cost.h"
#include "axiom/optimizer/PhysicalProperties.h"
#include "axiom/optimizer/RelationSet.h"
#include "velox/core/PlanNode.h"

namespace facebook::axiom::optimizer {

enum class MemoOpKind : uint8_t {
  kLeaf,
  kJoin,
  kUnnest,
  kExchange,
  kKeyShippingJoin,
};

AXIOM_DECLARE_ENUM_NAME(MemoOpKind);

/// Base class for DPhyp's slim memo entries. Each entry records
/// the choices DPhyp made for one subplan — kind, children, edge,
/// join type — not full IR data, which lives on the hypergraph and
/// the original tree IR.
class MemoOp {
 public:
  /// Cost of this subplan. Set once by the cost model immediately after
  /// construction and treated as immutable thereafter.
  Cost cost;

  virtual ~MemoOp() = default;

  MemoOpKind kind() const {
    return kind_;
  }

  bool is(MemoOpKind kind) const {
    return kind_ == kind;
  }

  /// Downcast to a known subclass. Caller must have checked `is(...)`.
  template <typename T>
  const T* as() const {
    return static_cast<const T*>(this);
  }

  /// Set of relations covered by this subplan.
  virtual RelationSet cover() const = 0;

  /// Global (across-tasks) partitioning of this subplan's output.
  /// `kUnspecified` unless an `ExchangeOp` establishes a partitioning, or a
  /// `JoinOp` over inputs co-partitioned on its keys inherits one. Set at
  /// construction; every op leaves it unspecified at `numWorkers=1`.
  const Partitioning& outputPartitioning() const {
    return outputPartitioning_;
  }

  /// Per-driver ordering and grouping of this subplan's output (see
  /// `DriverOrder`), by kind:
  /// - leaf: its relation's `PhysicalProperties::probeDriverOrder()`;
  /// - join that keeps its left input's rows: the left input's;
  /// - unnest: its input's;
  /// - exchange: `DriverOrder::afterExchange()` of its partitioning;
  /// - any other join, including a key-shipping join: none.
  const DriverOrderVector& outputDriverOrder() const {
    return outputDriverOrder_;
  }

 protected:
  MemoOp(
      Cost cost,
      MemoOpKind kind,
      Partitioning outputPartitioning,
      DriverOrderVector outputDriverOrder)
      : cost{cost},
        kind_{kind},
        outputPartitioning_{std::move(outputPartitioning)},
        outputDriverOrder_{std::move(outputDriverOrder)} {}

 private:
  const MemoOpKind kind_;
  const Partitioning outputPartitioning_;
  const DriverOrderVector outputDriverOrder_;
};

using MemoOpCP = const MemoOp*;

/// Leaf entry: a single relation. The IR node lives at
/// `graph.relation(relationId).node()`.
class LeafOp : public MemoOp {
 public:
  const int8_t relationId;

  LeafOp(
      Cost cost,
      int8_t id,
      Partitioning outputPartitioning,
      DriverOrderVector outputDriverOrder)
      : MemoOp{cost, MemoOpKind::kLeaf, std::move(outputPartitioning), std::move(outputDriverOrder)},
        relationId{id} {}

  RelationSet cover() const override {
    return RelationSet::singleton(relationId);
  }
};

/// Combines two child subplans via the predicate at
/// `graph.edges()[edgeIndex]`. Key edges contribute additional hash keys and
/// filter edges become a Filter above the join. `joinType` records the chosen
/// physical orientation.
class JoinOp : public MemoOp {
 public:
  MemoOpCP const left;
  MemoOpCP const right;
  const size_t edgeIndex;
  const velox::core::JoinType joinType;

  /// True when this candidate is an antijoin played in its reversed
  /// (build-on-the-preserved-side) orientation, lowered at emit to a
  /// kRightSemiProject + Filter(not mark) + Project. A null-aware antijoin
  /// carrying an extra filter has no valid reversed form (Velox forbids a
  /// null-aware kRightSemiProject with an internal filter) and stays native.
  const bool reversedAnti;

  /// Additional inner equi-join edges that also cross this join's partition
  /// and supply hash keys. Standard DPhyp conjoins all predicates connecting
  /// the two subgraphs; with a cyclic join graph more than one edge can cross a
  /// single partition. Empty for the common single-edge join; every entry is a
  /// `kInner` equi-edge.
  const std::vector<size_t> keyEdges;

  /// Inner equi-join edges evaluated by a Filter above this join. The join
  /// keeps both inputs' columns, so their equalities remain readable without
  /// participating in the partitioning decision.
  const std::vector<size_t> filterEdges;

  JoinOp(
      Cost cost,
      MemoOpCP leftChild,
      MemoOpCP rightChild,
      size_t edge,
      velox::core::JoinType type,
      bool reversedAnti = false,
      std::vector<size_t> keyEdges = {},
      std::vector<size_t> filterEdges = {},
      Partitioning outputPartitioning = {});

  /// Returns the Velox join type a candidate with `joinType` and `reversedAnti`
  /// lowers to at emit. A reversed antijoin is synthesized from a
  /// `kRightSemiProject`, which passes through the same physical right input.
  static velox::core::JoinType emittedJoinType(
      velox::core::JoinType joinType,
      bool reversedAnti);

  RelationSet cover() const override {
    return cover_;
  }

 protected:
  JoinOp(
      MemoOpKind kind,
      Cost cost,
      MemoOpCP leftChild,
      MemoOpCP rightChild,
      size_t edge,
      velox::core::JoinType type,
      bool reversedAnti,
      std::vector<size_t> keyEdges,
      std::vector<size_t> filterEdges,
      Partitioning outputPartitioning);

 private:
  const RelationSet cover_;
};

/// A join of 'left', the probe, and 'right', the build side, that keeps the
/// probe in place and ships only its keys. The emitter lowers it to:
///
///   probe's state read again -> Aggregation(keys, arbitrary(return key) AS
///     ret) within each task -> Exchange to the build side's partitioning
///     -> inner Join with the build side -> Exchange on ret
///     -> Join with the probe.
///
/// The return key is the probe's partition key, so each reply lands on the
/// task that asked and the output is partitioned like the probe. Each task
/// sends each of its keys once, so each matching build row comes back once,
/// and far fewer rows move than when the probe is repartitioned.
///
/// Invariants:
/// - 'left' is a leaf that reads the loop state, hash-partitioned on one
///   column, the return key, which is not a join key.
/// - 'right' is a leaf partitioned on the join keys in order.
/// - 'joinType' is kInner or kLeft, with one edge and no key or filter edges.
class KeyShippingJoinOp : public JoinOp {
 public:
  /// Positions of the probe's join keys among the columns of its state read.
  const std::vector<uint32_t> keyPositions;
  /// Position of the return key among the columns of the probe's state read.
  const uint32_t returnPosition;
  /// The build side's join keys, aligned with 'keyPositions', as the edge
  /// names them.
  const ExprVector buildKeys;
  /// Tasks the probe runs on. Each sends its distinct keys.
  const int32_t numProbeTasks;

  KeyShippingJoinOp(
      Cost cost,
      MemoOpCP probe,
      MemoOpCP build,
      size_t edge,
      velox::core::JoinType type,
      std::vector<uint32_t> keyPositions,
      uint32_t returnPosition,
      ExprVector buildKeys,
      int32_t numProbeTasks);
};

/// Unnest entry: expands `input` by the Unnest relation at
/// `graph.edges()[edgeIndex].rightEndpoints()`, adding that relation to the
/// cover. Unary because an Unnest has no plan of its own — it produces rows
/// only for the input it expands — so a relation set containing the Unnest
/// relation is reachable only through this op, applied once the input relations
/// are covered. Which input it is applied to is the placement DPhyp costs.
class UnnestOp : public MemoOp {
 public:
  MemoOpCP const input;
  const size_t edgeIndex;

  /// Inner equi-join edges evaluated by a Filter above this Unnest. The
  /// expansion keeps the columns their equalities read.
  const std::vector<size_t> filterEdges;

  UnnestOp(
      Cost cost,
      MemoOpCP inputChild,
      size_t edge,
      RelationSet unnestRelation,
      std::vector<size_t> filterEdges);

  RelationSet cover() const override {
    return cover_;
  }

 private:
  const RelationSet cover_;
};

/// Memo entry for a remote exchange (repartition) wrapping `input`, lowered to
/// an `ir.Exchange` by `JoinTreeEmitter`. Its `outputPartitioning()` is the
/// target partitioning; its cost is the child's plus the shuffle, computed by
/// the candidate generator and passed in at construction.
class ExchangeOp : public MemoOp {
 public:
  MemoOpCP const input;

  ExchangeOp(Cost cost, MemoOpCP inputChild, const Partitioning& partitioning)
      : MemoOp{cost, MemoOpKind::kExchange, partitioning, DriverOrder::afterExchange(partitioning)},
        input{inputChild} {}

  RelationSet cover() const override {
    return input->cover();
  }
};

using ExchangeOpCP = const ExchangeOp*;

} // namespace facebook::axiom::optimizer

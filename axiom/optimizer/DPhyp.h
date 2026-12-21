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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "axiom/optimizer/JoinHypergraph.h"
#include "axiom/optimizer/MemoOp.h"
#include "axiom/optimizer/PlanSet.h"
#include "axiom/optimizer/RelationSet.h"
#include "folly/CancellationToken.h"
#include "folly/container/F14Map.h"

namespace facebook::axiom::optimizer {

class Builder;
class CostModel;

/// Bottom-up DP join-order enumeration over a `JoinHypergraph`
/// (Moerkotte/Neumann 2008 DPhyp: connected-subgraph + complement
/// enumeration).
///
/// Invariants:
///   - The hypergraph and builder passed to the constructor must outlive the
///     `DPhyp` instance.
///   - The hypergraph must contain at least two relations.
class DPhyp {
 public:
  /// `enumerationBudget` caps the number of connected-subgraph/complement pairs
  /// the DP evaluates before falling back to greedy (GOO) ordering; <= 0 means
  /// unlimited. See `OptimizerOptions::dphypEnumerationBudget`. `numWorkers` is
  /// the target task count: when > 1 the enumeration generates remote-exchange
  /// (repartition / broadcast) candidates; at 1 it stays single-fragment.
  /// `hashStageTasks` is the task count of a hash-partitioned stage; a
  /// broadcast into one is costed at that count. See
  /// `OptimizerOptions::hashStageTasks`. `broadcastSizeLimit` caps the
  /// estimated build size a broadcast candidate may replicate to every task
  /// (bytes); <= 0 disables broadcast. See
  /// `OptimizerOptions::broadcastSizeLimit`. `builder` interns the expressions
  /// that describe a candidate's output partitioning. Enumeration throws
  /// folly::OperationCancelled once `cancellationToken` is cancelled.
  DPhyp(
      const JoinHypergraph& graph,
      const CostModel& costModel,
      Builder& builder,
      int64_t enumerationBudget,
      int32_t numWorkers,
      int32_t hashStageTasks,
      int64_t broadcastSizeLimit,
      folly::CancellationToken cancellationToken);

  /// Runs the enumeration and returns the root `MemoOp` for the full relation
  /// set, or nullptr when no valid costable plan was produced. A nullptr
  /// return tells the caller to use its automatic fallback. The root is the
  /// first of these that can price a plan:
  /// - with non-empty 'groupingKeys', the keys an aggregation or
  ///   EnforceDistinct over the result groups on, the plan that is cheapest
  ///   with that grouping included (see `PlanSet::bestForGrouping`);
  /// - with non-empty 'preferredKeys', the plan that is cheapest once it keeps
  ///   rows with equal keys on one task (see `PlanSet::bestCoLocatedOn`);
  /// - the cheapest plan.
  MemoOpCP enumerate(
      const ExprVector& preferredKeys,
      const ExprVector& groupingKeys);

  /// Runs enumeration once and returns the optimal plan for each
  /// connected component in `components`. Each entry must be a connected
  /// relation set and together they must cover all relations. Use when
  /// the hypergraph is disconnected (genuine cross products); the caller
  /// combines the per-component plans with cross joins. Returns an empty
  /// vector when any component has no valid costable plan, telling the caller
  /// to use its automatic fallback.
  std::vector<MemoOpCP> enumerate(const std::vector<RelationSet>& components);

  /// Returns a plan for each connected component in `components` without
  /// costing, for when missing statistics leave `enumerate` without one.
  /// Follows the written join tree: each step joins the operands of the lowest
  /// written join it can, with the written left operand as the join's left
  /// input. Where no
  /// written join is valid, such as one that would be a cross join, joins the
  /// first connected pair of subplans in relation order.
  /// Plans are single-fragment: the caller distributes each join. Returns an
  /// empty vector when a component cannot be assembled.
  std::vector<MemoOpCP> joinInWrittenOrder(
      const std::vector<RelationSet>& components);

 private:
  // Implements `enumerate(components)` and, when `uncosted`,
  // `joinInWrittenOrder`.
  std::vector<MemoOpCP> planComponents(
      const std::vector<RelationSet>& components,
      bool uncosted);

  const JoinHypergraph& graph_;
  const CostModel& costModel_;
  Builder& builder_;
  const int64_t enumerationBudget_;
  const int32_t numWorkers_;
  const int32_t hashStageTasks_;
  const int64_t broadcastSizeLimit_;
  const folly::CancellationToken cancellationToken_;
  folly::F14NodeMap<RelationSet, PlanSet> memo_;

  // Owns the remote-exchange (repartition / broadcast) MemoOps the enumeration
  // creates to enforce a join's required input partitioning. They are children
  // of join candidates, not entries of any relation set's PlanSet, so they live
  // here for the optimizer's lifetime rather than in the memo map.
  std::vector<std::unique_ptr<MemoOp>> enforcementOps_;
};

} // namespace facebook::axiom::optimizer

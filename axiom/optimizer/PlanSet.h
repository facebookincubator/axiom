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

#include <memory>
#include <optional>
#include <vector>

#include "axiom/optimizer/MemoOp.h"
#include "axiom/optimizer/PhysicalProperties.h"

namespace facebook::axiom::optimizer {

class CostModel;
class JoinHypergraph;

/// The value the property-aware memo keeps per relation set: a set of physical
/// plans (each a `MemoOp`) that are *non-dominated* on global partitioning. A
/// plan that is pricier on cost survives if it is already partitioned a way a
/// downstream consumer needs, so converting another plan to that partitioning
/// (a remote shuffle) would cost more than the difference.
///
/// At a single worker, candidates carry no partitioning, so the set holds one
/// plan and behaves as the single-best memo. At `numWorkers > 1`, exchange
/// candidate generation creates plans of differing partitioning, which is what
/// exercises the cross-partitioning paths (`addPlan` dominance across classes,
/// and selection by `bestPartitionedAs` and `bestCoLocatedOn`).
///
/// Usage:
///   PlanSet& set = memo[relationSet];
///   set.addPlan(std::move(candidate), graph, costModel);   // shuffle-aware
///   auto [plan, cost] =
///       set.bestPartitionedAs(partitioning, graph, costModel);   // select
class PlanSet {
 public:
  /// A selected plan together with its cost, including the shuffle the
  /// selection charges a plan that lacks the requested property. `plan` is
  /// null when the set is empty.
  struct Selection {
    MemoOpCP plan{nullptr};
    Cost cost;
  };

  /// Reusable partitioned plans classified by partition-function family.
  struct PartitioningAlternatives {
    /// Connector-bucketed plans on subsets or permutations of the keys.
    std::vector<MemoOpCP> connectorBucketed;

    /// Standard-hash plans on subsets or permutations of the keys.
    std::vector<MemoOpCP> standardHash;
  };

  /// Inserts `candidate`, keeping the set non-dominated: drops `candidate` if
  /// an existing plan dominates it (cheaper even after a shuffle to convert
  /// into `candidate`'s partitioning), and drops any existing plan `candidate`
  /// dominates. Takes ownership; a dropped `candidate` is freed on return.
  void addPlan(
      std::unique_ptr<MemoOp> candidate,
      const JoinHypergraph& graph,
      const CostModel& costModel);

  /// Selects the plan that is cheapest once partitioned as `partitioning` (see
  /// `Partitioning::sameClassAs`). The selected plan might be partitioned
  /// differently; then its cost plus a shuffle is below the cost of every plan
  /// that is partitioned that way. Returns a null `plan` when the set is
  /// empty.
  Selection bestPartitionedAs(
      const Partitioning& partitioning,
      const JoinHypergraph& graph,
      const CostModel& costModel) const;

  /// Selects the plan that is cheapest once it co-locates rows on `keys`: all
  /// rows on one task, or hash-partitioned on a subset of `keys`. The selected
  /// plan might not co-locate them; then its cost plus a shuffle is below the
  /// cost of every plan that does. Returns a null `plan` when the set is
  /// empty.
  Selection bestCoLocatedOn(
      const ExprVector& keys,
      const JoinHypergraph& graph,
      const CostModel& costModel) const;

  /// Cheapest plan regardless of partitioning, or nullptr when empty.
  MemoOpCP cheapest() const;

  /// Plans partitioned on a non-empty subset or permutation of 'keys', grouped
  /// by connector bucketing versus standard hash. Null-replicating plans cannot
  /// be reused by an ordinary join.
  PartitioningAlternatives partitioningsOnSubsets(const ExprVector& keys) const;

  /// Output cardinality of this relation set — a relation-set fact, identical
  /// across the set's plans. nullopt when empty or unknown.
  std::optional<float> cardinality() const;

  bool empty() const {
    return plans_.empty();
  }

  /// The plans in the set.
  const std::vector<std::unique_ptr<MemoOp>>& plans() const {
    return plans_;
  }

 private:
  std::vector<std::unique_ptr<MemoOp>> plans_;
};

} // namespace facebook::axiom::optimizer

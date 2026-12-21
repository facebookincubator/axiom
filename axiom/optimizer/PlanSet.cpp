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

#include "axiom/optimizer/PlanSet.h"

#include <tuple>

#include "axiom/optimizer/CostModel.h"
#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/JoinHypergraph.h"

namespace facebook::axiom::optimizer {

namespace {

// Total order over plans so dominance and selection are independent of memo
// insertion order. Plans in one set cover the same relation set; the tuple
// distinguishes a join, an unnest of a plan, an exchange wrapping a plan, or a
// lone leaf, and last, the op's kind.
using TieKey = std::tuple<uint64_t, uint64_t, size_t, int, int, int>;
TieKey tieKey(MemoOpCP op) {
  const int kind = static_cast<int>(op->kind());
  if (op->is(MemoOpKind::kJoin) || op->is(MemoOpKind::kKeyShippingJoin)) {
    const auto* join = op->as<JoinOp>();
    return {
        join->left->cover().bits(),
        join->right->cover().bits(),
        join->edgeIndex,
        static_cast<int>(join->joinType),
        static_cast<int>(join->reversedAnti),
        kind};
  }
  if (op->is(MemoOpKind::kUnnest)) {
    const auto* unnest = op->as<UnnestOp>();
    return {unnest->input->cover().bits(), 0, unnest->edgeIndex, 0, 2, kind};
  }
  if (op->is(MemoOpKind::kExchange)) {
    const auto* exchange = op->as<ExchangeOp>();
    const auto& partitioning = exchange->outputPartitioning();
    return {
        exchange->input->cover().bits(),
        0,
        partitioning.keys.size(),
        static_cast<int>(partitioning.kind),
        1,
        kind};
  }
  return {
      static_cast<uint64_t>(op->as<LeafOp>()->relationId), 0, 0, 0, 0, kind};
}

// Cost of producing `target` partitioning from `op`: `op`'s own cost when it is
// already in `target`, else plus a remote shuffle. nullopt when the shuffle
// cost is unknown (so the conversion cannot be ranked). `op`'s cost is known by
// the PlanSet precondition (uncostable candidates never enter the set).
std::optional<float> costAsPartitioning(
    MemoOpCP op,
    const Partitioning& target,
    const JoinHypergraph& graph,
    const CostModel& costModel) {
  const float base = *op->cost.cost;
  if (op->outputPartitioning().sameClassAs(target)) {
    return base;
  }
  const std::optional<float> shuffle = costModel.shuffleCost(op, graph);
  if (!shuffle.has_value()) {
    return std::nullopt;
  }
  return base + *shuffle;
}

// Selects from 'plans' the plan that is cheapest once its partitioning
// satisfies 'satisfied', adding the cost of a shuffle to each plan whose
// partitioning does not, and 'consumerCost(plan, shuffled)', the cost of what
// runs over it.
template <typename Satisfied, typename ConsumerCost>
PlanSet::Selection bestSatisfying(
    const std::vector<std::unique_ptr<MemoOp>>& plans,
    Satisfied satisfied,
    ConsumerCost consumerCost,
    const JoinHypergraph& graph,
    const CostModel& costModel) {
  PlanSet::Selection result;
  std::optional<float> bestCost;
  TieKey bestKey;
  for (const auto& plan : plans) {
    std::optional<float> effective;
    const bool shuffled = !satisfied(plan->outputPartitioning());
    if (!shuffled) {
      effective = plan->cost.cost;
    } else if (plan->cost.cost.has_value()) {
      const std::optional<float> shuffle =
          costModel.shuffleCost(plan.get(), graph);
      if (shuffle.has_value()) {
        effective = *plan->cost.cost + *shuffle;
      }
    }
    effective = add(effective, consumerCost(plan.get(), shuffled));
    if (!effective.has_value()) {
      continue;
    }
    const TieKey key = tieKey(plan.get());
    if (result.plan == nullptr || *effective < *bestCost ||
        (*effective == *bestCost && key < bestKey)) {
      bestCost = effective;
      bestKey = key;
      result.plan = plan.get();
      result.cost = plan->cost;
      result.cost.cost = effective;
    }
  }
  return result;
}

// A consumer that adds no cost.
std::optional<float> noConsumer(MemoOpCP /*plan*/, bool /*shuffled*/) {
  return 0.0f;
}

// True when 'plan' reaches the partitioning of 'other', grouped on every entry
// of 'groupingKeys' that 'other' is grouped on, at no greater cost: cheaper, or
// equal with a tiebreak no greater.
bool dominates(
    MemoOpCP plan,
    MemoOpCP other,
    const ExprVector& groupingKeys,
    const JoinHypergraph& graph,
    const CostModel& costModel) {
  const Partitioning& target = other->outputPartitioning();
  const ExprVector otherGrouped =
      DriverOrder::groupedKeys(other->outputDriverOrder(), groupingKeys);
  if (!otherGrouped.empty() &&
      (!plan->outputPartitioning().sameClassAs(target) ||
       !PlanObjectSet::fromObjects(
            DriverOrder::groupedKeys(plan->outputDriverOrder(), groupingKeys))
            .containsAll(otherGrouped))) {
    return false;
  }
  const std::optional<float> cost =
      costAsPartitioning(plan, target, graph, costModel);
  if (!cost.has_value()) {
    return false;
  }
  const float otherCost = *other->cost.cost;
  return *cost < otherCost ||
      (*cost == otherCost && tieKey(plan) <= tieKey(other));
}

// True when 'partitioning' keeps rows with equal 'keys' on one task: all rows
// on one task, or hash-partitioned on a subset of 'keys'.
bool coLocatesOn(const Partitioning& partitioning, const ExprVector& keys) {
  return partitioning.is(PartitionKind::kGather) ||
      partitioning.coLocates(keys);
}

} // namespace

void PlanSet::addPlan(
    std::unique_ptr<MemoOp> candidate,
    const JoinHypergraph& graph,
    const CostModel& costModel,
    const ExprVector& groupingKeys) {
  // An uncostable plan cannot be ranked. Only a leaf with unknown cardinality
  // reaches here (uncostable joins are dropped before insertion), and a
  // relation has exactly one leaf, so keep it as the lone incomparable entry;
  // downstream cardinality checks then bail on the unknown cost.
  if (!candidate->cost.cost.has_value()) {
    plans_.push_back(std::move(candidate));
    return;
  }

  // Drop the candidate if an existing plan dominates it; otherwise drop every
  // existing plan the candidate dominates.
  for (const auto& existing : plans_) {
    if (dominates(
            existing.get(), candidate.get(), groupingKeys, graph, costModel)) {
      return;
    }
  }
  std::erase_if(plans_, [&](const std::unique_ptr<MemoOp>& existing) {
    return dominates(
        candidate.get(), existing.get(), groupingKeys, graph, costModel);
  });

  plans_.push_back(std::move(candidate));
}

PlanSet::Selection PlanSet::bestPartitionedAs(
    const Partitioning& partitioning,
    const JoinHypergraph& graph,
    const CostModel& costModel) const {
  return bestSatisfying(
      plans_,
      [&](const Partitioning& planPartitioning) {
        return planPartitioning.sameClassAs(partitioning);
      },
      noConsumer,
      graph,
      costModel);
}

PlanSet::Selection PlanSet::bestCoLocatedOn(
    const ExprVector& keys,
    const JoinHypergraph& graph,
    const CostModel& costModel) const {
  return bestSatisfying(
      plans_,
      [&](const Partitioning& partitioning) {
        return coLocatesOn(partitioning, keys);
      },
      noConsumer,
      graph,
      costModel);
}

PlanSet::Selection PlanSet::bestForGrouping(
    const ExprVector& partitionKeys,
    const ExprVector& groupingKeys,
    const JoinHypergraph& graph,
    const CostModel& costModel) const {
  return bestSatisfying(
      plans_,
      [&](const Partitioning& partitioning) {
        return partitionKeys.empty() ||
            coLocatesOn(partitioning, partitionKeys);
      },
      [&](MemoOpCP plan, bool shuffled) {
        return costModel.groupingCost(
            plan,
            groupingKeys,
            shuffled ? ExprVector{}
                     : DriverOrder::groupedKeys(
                           plan->outputDriverOrder(), groupingKeys));
      },
      graph,
      costModel);
}

MemoOpCP PlanSet::cheapest() const {
  // Hot path: until exchange candidates create differing partitionings every
  // set holds one plan, so skip the ranking scan. Returns the lone plan even if
  // uncostable (a leaf with unknown cardinality), matching the all-uncostable
  // fallback below.
  if (plans_.size() == 1) {
    return plans_.front().get();
  }
  MemoOpCP result = nullptr;
  std::optional<float> bestCost;
  TieKey bestKey;
  for (const auto& plan : plans_) {
    if (!plan->cost.cost.has_value()) {
      continue;
    }
    const float cost = *plan->cost.cost;
    const TieKey key = tieKey(plan.get());
    if (result == nullptr || cost < *bestCost ||
        (cost == *bestCost && key < bestKey)) {
      bestCost = cost;
      bestKey = key;
      result = plan.get();
    }
  }
  // All entries uncostable: a lone leaf with unknown cardinality. Return it so
  // callers can build on it and drop the result as uncostable.
  if (result == nullptr && !plans_.empty()) {
    return plans_.front().get();
  }
  return result;
}

PlanSet::PartitioningAlternatives PlanSet::partitioningsOnSubsets(
    const ExprVector& keys) const {
  PartitioningAlternatives result;
  for (const auto& plan : plans_) {
    const auto& partitioning = plan->outputPartitioning();
    if (!plan->cost.cost.has_value() ||
        partitioning.kind != PartitionKind::kPartitioned ||
        partitioning.replicateNullsAndAny || !partitioning.coLocates(keys)) {
      continue;
    }
    if (partitioning.partitionType != nullptr) {
      result.connectorBucketed.push_back(plan.get());
    } else {
      result.standardHash.push_back(plan.get());
    }
  }
  return result;
}

std::optional<float> PlanSet::cardinality() const {
  if (plans_.empty()) {
    return std::nullopt;
  }
  return plans_.front()->cost.cardinality;
}

} // namespace facebook::axiom::optimizer

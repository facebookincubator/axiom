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

#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/common/Zip.h"

#include <algorithm>
#include <cmath>
#include <vector>

#include "axiom/optimizer/Cost.h"
#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/ExprEstimator.h"
#include "axiom/optimizer/JoinConstraints.h"
#include "axiom/optimizer/JoinFanout.h"
#include "axiom/optimizer/QueryGraph.h"
#include "axiom/optimizer/TableAccessHandle.h"
#include "axiom/optimizer/UnionConstraints.h"

namespace facebook::axiom::optimizer {

namespace {

constexpr float kDefaultLeafCardinality = 1;

std::span<const ExprCP> toSpan(const ExprVector& exprs) {
  return {exprs.data(), exprs.size()};
}

// Merges 'from' into 'into', keeping existing entries (the two sides of a
// join have disjoint column-id spaces, so there is no real conflict).
void mergeConstraints(const ConstraintMap& from, ConstraintMap& into) {
  for (const auto& [id, value] : from) {
    into.emplace(id, value);
  }
}

// Scales a scan's estimated row count by a TABLESAMPLE SYSTEM rate, if one is
// set. Modeled as a scan-level selectivity, so it applies whether the row count
// came from connector stats or the base-table fallback.
void applySampleRate(const BaseTable& baseTable, Estimate& estimate) {
  if (!baseTable.sampledPercentage.has_value() ||
      !estimate.cardinality.has_value()) {
    return;
  }

  const float fraction = *baseTable.sampledPercentage / 100.0f;
  estimate.cardinality = std::max(1.0f, *estimate.cardinality * fraction);
}

// Returns 'estimate' over 'to', where 'to[i]' takes the statistics of
// 'from[i]'.
Estimate remap(
    const Estimate& estimate,
    const ColumnVector& from,
    const ColumnVector& to) {
  VELOX_CHECK_EQ(from.size(), to.size());
  Estimate result;
  result.cardinality = estimate.cardinality;
  result.maxCardinality = estimate.maxCardinality;
  for (size_t i = 0; i < from.size(); ++i) {
    result.constraints.insert_or_assign(
        to[i], value(estimate.constraints, from[i]));
  }
  return result;
}

// Combines the estimates of the loop's state after each round, the anchor's
// first, into one that holds for every iteration: the anchor's row count, and
// each column combined as a union's column is, except its NDV, which is the
// largest round's since the state holds one round's values. Every round's row
// count is known and at most the anchor's.
Estimate combineRounds(
    const std::vector<Estimate>& rounds,
    const ColumnVector& columns) {
  std::vector<std::optional<float>> cardinalities;
  cardinalities.reserve(rounds.size());
  for (const Estimate& round : rounds) {
    cardinalities.push_back(round.cardinality);
  }

  Estimate result;
  result.cardinality = rounds.front().cardinality;
  for (ColumnCP column : columns) {
    std::vector<const Value*> values;
    std::optional<float> largestNdv{0.0f};
    for (const Estimate& round : rounds) {
      values.push_back(&value(round.constraints, column));
      largestNdv = maxOf(largestNdv, values.back()->cardinality);
    }
    Value combined = UnionConstraints::combine(values, cardinalities);
    combined.cardinality = largestNdv;
    result.constraints.insert_or_assign(column, std::move(combined));
  }
  return result;
}

// Enforces the invariant that a column's NDV cannot exceed the row count. Caps
// each output column's known NDV at 'estimate.cardinality', materializing a
// constraint for a column that would otherwise fall back to an uncapped
// base-table NDV (e.g. a column a pushed-down filter did not refine). An
// unknown NDV stays unknown; a no-op when the cardinality is unknown.
void capNdvAtCardinality(const ColumnVector& columns, Estimate& estimate) {
  if (!estimate.cardinality.has_value()) {
    return;
  }
  for (ColumnCP column : columns) {
    const Value& current = value(estimate.constraints, column);
    if (current.cardinality.has_value() &&
        *current.cardinality > *estimate.cardinality) {
      Value capped = current;
      capped.cardinality = *estimate.cardinality;
      estimate.constraints.insert_or_assign(column, std::move(capped));
    }
  }
}

// The number of groups 'key' forms: its distinct values, plus one for its
// nulls when it has any. An all-null key forms the one null group.
std::optional<float> groupsOf(const Value& key) {
  if (key.nullFraction == 1.0f) {
    return 1.0f;
  }
  if (key.nullFraction.has_value() && *key.nullFraction > 0) {
    return add(key.cardinality, 1.0f);
  }
  return key.cardinality;
}

// The smaller of two row bounds. An unknown bound limits nothing.
std::optional<float> tighterBound(
    std::optional<float> lhs,
    std::optional<float> rhs) {
  if (!lhs.has_value()) {
    return rhs;
  }
  if (!rhs.has_value()) {
    return lhs;
  }
  return std::min(*lhs, *rhs);
}

// The statistics of a grouping key's output column, one row per group out of
// 'numGroups'. The key keeps its values, so its bounds, size and nullability,
// and its NDV is at most 'numGroups'. Its nulls form one of its own groups.
// Assumes each of the key's groups pairs with equally many groups of the other
// keys, so the null fraction is one over the key's groups. The true fraction
// of a boolean key no longer describes the rows and is unknown.
Value groupingKeyValue(const Value& key, std::optional<float> numGroups) {
  // An unknown 'numGroups' bounds nothing.
  const auto atMostNumGroups = [&](std::optional<float> count) {
    return numGroups.has_value() ? minOf(count, numGroups) : count;
  };
  Value result = key;
  result.cardinality = atMostNumGroups(key.cardinality);
  result.trueFraction = std::nullopt;
  if (key.nullFraction.has_value() && *key.nullFraction > 0) {
    const std::optional<float> groups = atMostNumGroups(groupsOf(key));
    result.nullFraction =
        groups.has_value() ? std::optional<float>{1 / *groups} : std::nullopt;
  }
  return result;
}

// The row count of a left or right join that emits each row of its kept side
// once, whatever the key NDVs. Nullopt for any other join.
std::optional<float> keptRowsOfOuterJoin(
    velox::core::JoinType joinType,
    const Join::Sides& emittedOnce,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality) {
  switch (joinType) {
    case velox::core::JoinType::kLeft:
      return emittedOnce.left ? leftCardinality : std::nullopt;
    case velox::core::JoinType::kRight:
      return emittedOnce.right ? rightCardinality : std::nullopt;
    default:
      return std::nullopt;
  }
}

// Returns the rows 'join' of 'leftCardinality' and 'rightCardinality' rows
// outputs, with key statistics 'keys'. An outer join that emits each row of
// its kept side once outputs that side's rows. Any other join refines
// 'constraints' by the join filter and gives a semi project join's mark its
// fractions (see `JoinFanout::outputCardinality`).
std::optional<float> joinRows(
    const Join& join,
    const Join::Sides& emittedOnce,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    const std::optional<JoinFanout::KeyStatistics>& keys,
    ConstraintMap& constraints) {
  if (const auto kept = keptRowsOfOuterJoin(
          join.joinType(), emittedOnce, leftCardinality, rightCardinality)) {
    return kept;
  }
  const std::optional<float> matched = keys.has_value()
      ? JoinFanout::matchedPairs(*keys, leftCardinality, rightCardinality)
      : std::nullopt;
  return maxOf(
      1.0f,
      JoinFanout::outputCardinality(
          join.joinType(),
          leftCardinality,
          rightCardinality,
          matched,
          keys,
          join.nullAware(),
          join.filter(),
          Join::projectsMark(join.joinType()) ? join.markColumn() : nullptr,
          constraints));
}

// The most rows a join of 'joinType' can emit given the bounds of its inputs.
// An input whose rows each appear at most once in the output (see
// `Join::emittedOnceSides`) bounds it, since every output row carries one of
// them, and a counting join emits only left rows, each at most once. Otherwise
// every pair of rows may match, and a full join also emits each row that
// matches nothing: at most max(left * right, left + right) rows.
std::optional<float> maxRowsOfJoin(
    velox::core::JoinType joinType,
    const Join::Sides& emittedOnce,
    std::optional<float> leftMax,
    std::optional<float> rightMax) {
  if (velox::core::isCountingJoin(joinType)) {
    return leftMax;
  }
  if (emittedOnce.left || emittedOnce.right) {
    return tighterBound(
        emittedOnce.left ? leftMax : std::nullopt,
        emittedOnce.right ? rightMax : std::nullopt);
  }
  const std::optional<float> pairs = mul(leftMax, rightMax);
  if (joinType == velox::core::JoinType::kFull) {
    return maxOf(pairs, add(leftMax, rightMax));
  }
  return pairs;
}

// The share of 'join's 'cardinality' output rows on which the join null-extends
// the columns of each side: the rows of the other side that match nothing.
// 'keys' gives each side's matched fraction. Unknown when the join has a
// filter, which the key NDVs do not account for, when a cardinality or 'keys'
// is unknown, or for a side the join does not null-extend.
struct NullExtendedShares {
  std::optional<float> left;
  std::optional<float> right;
};

NullExtendedShares nullExtendedShares(
    const Join& join,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> cardinality,
    const std::optional<JoinFanout::KeyStatistics>& keys) {
  using velox::core::JoinType;
  const JoinType joinType = join.joinType();
  if (joinType != JoinType::kLeft && joinType != JoinType::kRight &&
      joinType != JoinType::kFull) {
    return {};
  }
  if (!join.filter().empty() || !cardinality.has_value() ||
      !leftCardinality.has_value() || !rightCardinality.has_value() ||
      !keys.has_value()) {
    return {};
  }
  const JoinFanout::MatchedFractions matched =
      JoinFanout::matchedFractions(*keys);
  const auto unmatchedShare = [&](float rows, float matchedFraction) {
    return std::min(1.0f, rows * (1 - matchedFraction) / *cardinality);
  };
  NullExtendedShares shares;
  if (joinType != JoinType::kLeft) {
    shares.left = unmatchedShare(*rightCardinality, matched.right);
  }
  if (joinType != JoinType::kRight) {
    shares.right = unmatchedShare(*leftCardinality, matched.left);
  }
  return shares;
}

// Adds to 'constraints' the constraints of each of 'join's output columns that
// differs from its source. A null-extended output holds its source's values and
// NULLs: the same NDV and range, and NULLs on the share 'shares' gives of the
// rows besides its own.
void addOutputConstraints(
    const Join& join,
    const NullExtendedShares& shares,
    ConstraintMap& constraints) {
  const Join::Sides preserved = Join::preservedSides(join.joinType());
  const auto leftColumns =
      PlanObjectSet::fromObjects(join.left()->outputColumns());
  for (auto [output, source] :
       zip(join.outputColumns(), join.sourceColumns())) {
    if (output == source) {
      continue;
    }
    Value outputValue = value(constraints, source);
    const bool fromLeft = leftColumns.contains(source);
    if (!(fromLeft ? preserved.left : preserved.right)) {
      const std::optional<float> share = fromLeft ? shares.left : shares.right;
      outputValue.nullable = true;
      if (share.has_value() && outputValue.nullFraction.has_value()) {
        outputValue.nullFraction =
            *share + (1 - *share) * *outputValue.nullFraction;
      } else {
        outputValue.nullFraction = std::nullopt;
      }
    }
    constraints.insert_or_assign(output, std::move(outputValue));
  }
}

} // namespace

std::optional<float> Estimate::numGroups(const ExprVector& keys) const {
  std::optional<float> product{1.0f};
  for (ExprCP key : keys) {
    product = mul(product, groupsOf(value(constraints, key)));
  }
  if (!product.has_value()) {
    return std::nullopt;
  }
  return tighterBound(cardinality, product);
}

const Estimate& EstimateProvider::estimate(NodeCP node) {
  if (parent_ != nullptr && node->requiredStates().empty()) {
    return parent_->estimate(node);
  }
  auto it = byNode_.find(node);
  if (it != byNode_.end()) {
    return it->second;
  }
  Estimate result = compute(node);
  if (result.cardinality.has_value()) {
    result.maxCardinality = result.cardinality;
  }
  capNdvAtCardinality(node->outputColumns(), result);

  // A known max cardinality, which a known cardinality equals, is finite,
  // since estimate arithmetic saturates (see EstimateMath.h), and at least 1.
  if (result.maxCardinality.has_value()) {
    VELOX_CHECK(
        std::isfinite(*result.maxCardinality),
        "Max cardinality is not finite. Node: {}",
        node->nodeTypeName());
    VELOX_CHECK_GE(
        *result.maxCardinality,
        1.0f,
        "Max cardinality must be at least 1. Node: {}",
        node->nodeTypeName());
  }
  return byNode_.emplace(node, std::move(result)).first->second;
}

const Estimate& EstimateProvider::estimateLoopState(
    const FixedPoint& loop,
    NodeCP anchor) {
  constexpr int32_t kNumRounds = 3;

  const ColumnVector& columns = loop.outputColumns();
  ColumnCP key = columns.front();
  for (const auto& input : loop.invariantInputs()) {
    loopInputs_.insert_or_assign(input.name, input.node);
  }

  // A parent's copy would describe the loop under another state of an
  // enclosing loop, so only this provider's counts.
  if (const auto it = byLoop_.find(key); it != byLoop_.end()) {
    return it->second;
  }

  // A state that is unknown, or that has more rows than the anchor after some
  // round, is unknown, and the remaining rounds are skipped.
  const auto estimateState = [&]() -> Estimate {
    std::vector<Estimate> rounds;
    rounds.push_back(remap(estimate(anchor), anchor->outputColumns(), columns));
    const std::optional<float> anchorRows = rounds.front().cardinality;
    if (!anchorRows.has_value()) {
      return {};
    }
    for (int32_t i = 0; i < kNumRounds; ++i) {
      // The scratch provider holds this round's state and asks this provider
      // for the rest: a node that reads no state, and the state of an
      // enclosing loop.
      EstimateProvider scratch;
      scratch.parent_ = this;
      scratch.byLoop_.emplace(key, rounds.back());
      rounds.push_back(remap(
          scratch.estimate(loop.step()),
          loop.step()->outputColumns(),
          columns));
      const std::optional<float> rows = rounds.back().cardinality;
      if (!rows.has_value() || *rows > *anchorRows) {
        return {};
      }
    }
    return combineRounds(rounds, columns);
  };
  return byLoop_.emplace(key, estimateState()).first->second;
}

const Estimate* EstimateProvider::findLoopState(ColumnCP key) const {
  if (const auto it = byLoop_.find(key); it != byLoop_.end()) {
    return &it->second;
  }
  return parent_ != nullptr ? parent_->findLoopState(key) : nullptr;
}

NodeCP EstimateProvider::findLoopInput(Name name) const {
  if (const auto it = loopInputs_.find(name); it != loopInputs_.end()) {
    return it->second;
  }
  return parent_ != nullptr ? parent_->findLoopInput(name) : nullptr;
}

Estimate EstimateProvider::compute(NodeCP node) {
  switch (node->nodeType()) {
    case NodeType::kScan: {
      const auto* scan = node->as<Scan>();
      const auto* baseTable = scan->baseTable();
      Estimate result;
      // A connector that takes a filter reports the statistics of the rows it
      // will return, so the scan's own estimate needs no selectivity of its
      // own.
      if (!baseTable->filteredCardinality.has_value()) {
        // The post-filter row count is not known; propagate the unknown rather
        // than falling back to a fabricated estimate.
        result.cardinality = std::nullopt;
      } else if (*baseTable->filteredCardinality > 0) {
        // Connector filtered-stats pass populated the post-filter row count.
        result.cardinality = std::max(1.0f, *baseTable->filteredCardinality);
      } else if (
          scan->scanHandle() != nullptr &&
          !scan->scanHandle()->acceptedFilters.empty()) {
        // No connector stats: the rows the accepted filters keep are unknown.
        result.cardinality = std::nullopt;
      } else if (baseTable->schemaTable != nullptr) {
        // filteredCardinality == 0: no connector stats.
        result.cardinality = maxOf(1.0f, baseTable->schemaTable->cardinality);
      } else {
        // No base-table statistics: cardinality is unknown.
        result.cardinality = std::nullopt;
      }

      applySampleRate(*baseTable, result);
      return result;
    }

    case NodeType::kFilter: {
      const auto* filter = node->as<Filter>();
      const auto& input = estimate(filter->input());
      Estimate result = input;
      const auto sel = conjunctsSelectivity(
          result.constraints,
          toSpan(filter->predicates()),
          /*updateConstraints=*/true);
      // Unknown filter selectivity propagates: the output cardinality is
      // unknown rather than the unfiltered input cardinality.
      const std::optional<float> selectivity = sel.has_value()
          ? std::optional<float>{sel->trueFraction}
          : std::nullopt;
      result.cardinality = maxOf(1.0f, mul(input.cardinality, selectivity));
      return result;
    }

    case NodeType::kAggregate: {
      const auto* aggregate = node->as<Aggregation>();
      const auto& input = estimate(aggregate->input());
      const auto& groupingKeys = aggregate->groupingKeys();
      // Each grouping key takes the estimate of its expression over the
      // input's.
      Estimate withKeys = input;
      ExprEstimator estimator{withKeys.constraints};
      for (ExprCP key : groupingKeys) {
        estimator.estimate(key);
      }
      Estimate result;
      // The partial passes its input's statistics on, so the final step
      // estimates its results from its arguments (see `AggregateStep`), as the
      // aggregate before the split does.
      if (aggregate->step() == AggregateStep::kPartial) {
        result.constraints = input.constraints;
      }
      if (groupingKeys.empty()) {
        result.cardinality = 1;
      } else {
        result.cardinality = maxOf(1.0f, withKeys.numGroups(groupingKeys));
        result.maxCardinality = input.maxCardinality;
      }
      // An aggregate emits one row per group, so each output column has at most
      // `cardinality` distinct values. Output columns are the grouping keys,
      // then the aggregates, positionally.
      const std::optional<float> numGroups = result.cardinality;
      const auto& outputColumns = aggregate->outputColumns();
      for (size_t i = 0; i < outputColumns.size(); ++i) {
        if (i < groupingKeys.size()) {
          result.constraints.insert_or_assign(
              outputColumns[i],
              groupingKeyValue(
                  value(withKeys.constraints, groupingKeys[i]), numGroups));
        } else {
          result.constraints.insert_or_assign(
              outputColumns[i],
              estimator.estimateAggregate(
                  *aggregate->aggregates()[i - groupingKeys.size()],
                  numGroups));
        }
      }
      return result;
    }

    case NodeType::kLimit:
    case NodeType::kTopN: {
      const auto count = node->is(NodeType::kLimit) ? node->as<Limit>()->count()
                                                    : node->as<TopN>()->count();
      const float limitCount = std::max(1.0f, static_cast<float>(count));
      Estimate result = estimate(node->inputs()[0]);
      result.cardinality = minOf(result.cardinality, limitCount);
      result.maxCardinality = tighterBound(result.maxCardinality, limitCount);
      return result;
    }

    case NodeType::kUnnest: {
      const auto* unnest = node->as<Unnest>();
      const auto& input = estimate(unnest->input());
      Estimate result;
      result.constraints = input.constraints;
      result.cardinality =
          maxOf(1.0f, mul(input.cardinality, kDefaultUnnestFanout));
      // Each unnested column takes the statistics of the array elements, or
      // of the map keys or values, it comes from. An Unnest also emits NULL
      // for each empty value it keeps with a marker, and past the end of a
      // shorter value when it unnests several: in a share of the rows the
      // estimate does not know.
      const bool padsWithNull = unnest->markerColumn() != nullptr ||
          unnest->unnestExpressions().size() > 1;
      ConstraintMap expressions = input.constraints;
      ExprEstimator estimator{expressions};
      for (size_t i = 0; i < unnest->unnestExpressions().size(); ++i) {
        const Value expanded =
            estimator.estimate(unnest->unnestExpressions()[i]);
        const auto& columns = unnest->unnestColumns()[i];
        for (size_t j = 0; j < columns.size(); ++j) {
          if (const Value* child = expanded.child(static_cast<uint32_t>(j))) {
            Value unnested = *child;
            if (padsWithNull) {
              unnested.nullable = true;
              unnested.nullFraction = std::nullopt;
            }
            result.constraints.insert_or_assign(
                columns[j], std::move(unnested));
          }
        }
      }
      return result;
    }

    case NodeType::kIndexLookupJoin: {
      const auto* join = node->as<IndexLookupJoin>();
      Estimate result;
      if (join->joinType() == velox::core::JoinType::kLeft &&
          join->index()->distribution.numKeysUnique() >=
              join->lookupKeys().size()) {
        const auto& probe = estimate(join->probe());
        result.cardinality = probe.cardinality;
        result.maxCardinality = probe.maxCardinality;
      }
      return result;
    }

    case NodeType::kUnionAll: {
      const auto* unionAll = node->as<UnionAll>();
      const auto inputs = unionAll->inputs();
      Estimate result;
      // Sum of children. Unknown propagates: an unknown child cardinality
      // makes the union cardinality unknown.
      std::optional<float> total{0.0f};
      result.maxCardinality = 0.0f;
      std::vector<std::optional<float>> cardinalities;
      for (NodeCP input : inputs) {
        const Estimate& inputEstimate = estimate(input);
        cardinalities.push_back(inputEstimate.cardinality);
        total = add(total, inputEstimate.cardinality);
        result.maxCardinality =
            add(result.maxCardinality, inputEstimate.maxCardinality);
      }
      result.cardinality = maxOf(1.0f, total);
      const auto& outputColumns = unionAll->outputColumns();
      for (size_t i = 0; i < outputColumns.size(); ++i) {
        std::vector<const Value*> inputValues;
        inputValues.reserve(inputs.size());
        for (size_t j = 0; j < inputs.size(); ++j) {
          inputValues.push_back(&value(
              estimate(inputs[j]).constraints, unionAll->legColumns()[j][i]));
        }
        result.constraints.insert_or_assign(
            outputColumns[i],
            UnionConstraints::combine(inputValues, cardinalities));
      }
      return result;
    }

    case NodeType::kValues: {
      const auto* values = node->as<Values>();
      Estimate result;
      if (values->rows() != nullptr) {
        result.cardinality = std::max<float>(1, values->rows()->array().size());
      } else {
        result.cardinality = kDefaultLeafCardinality;
      }
      return result;
    }

    case NodeType::kJoin: {
      const auto* join = node->as<Join>();
      const auto& left = estimate(join->left());
      const auto& right = estimate(join->right());
      Estimate result;
      mergeConstraints(left.constraints, result.constraints);
      mergeConstraints(right.constraints, result.constraints);

      const Join::Sides emittedOnce = Join::emittedOnceSides(
          join->joinType(),
          join->left(),
          join->right(),
          join->leftKeys(),
          join->rightKeys());
      const std::optional<JoinFanout::KeyStatistics> keys =
          JoinFanout::keyStatistics(
              join->leftKeys(),
              join->rightKeys(),
              join->nullAsValue(),
              result.constraints,
              left.cardinality,
              right.cardinality);
      result.cardinality = joinRows(
          *join,
          emittedOnce,
          left.cardinality,
          right.cardinality,
          keys,
          result.constraints);
      result.maxCardinality = maxRowsOfJoin(
          join->joinType(),
          emittedOnce,
          left.maxCardinality,
          right.maxCardinality);
      const NullExtendedShares shares = nullExtendedShares(
          *join, left.cardinality, right.cardinality, result.cardinality, keys);
      JoinConstraints::refineInnerKeys(
          join->joinType(),
          join->leftKeys(),
          join->rightKeys(),
          result.constraints);
      addOutputConstraints(*join, shares, result.constraints);
      return result;
    }

    case NodeType::kVectorSearch: {
      // A search of indexes finds up to 'k' rows for each pair of a query row
      // and a matching index. A search of rows finds up to 'k' rows for each
      // query row, among the rows it matches; its query side is `left`. A left
      // search keeps every left row.
      const auto* search = node->as<VectorSearch>();
      const auto& left = estimate(search->left());
      const auto& right = estimate(search->right());
      Estimate result;
      mergeConstraints(left.constraints, result.constraints);
      mergeConstraints(right.constraints, result.constraints);
      const std::optional<float> matched = JoinFanout::estimateJoinCardinality(
          left.cardinality,
          right.cardinality,
          search->leftKeys(),
          search->rightKeys(),
          /*nullKeysMatch=*/false,
          result.constraints);
      const float k = static_cast<float>(search->k());
      const std::optional<float> maxPairs =
          mul(left.maxCardinality, right.maxCardinality);
      if (search->searchesIndexes()) {
        result.cardinality = mul(matched, k);
        result.maxCardinality = mul(maxPairs, k);
      } else {
        result.cardinality = minOf(matched, mul(left.cardinality, k));
        result.maxCardinality =
            tighterBound(maxPairs, mul(left.maxCardinality, k));
      }
      if (search->joinType() == velox::core::JoinType::kLeft) {
        result.cardinality = maxOf(left.cardinality, result.cardinality);
      }
      JoinConstraints::refineInnerKeys(
          search->joinType(),
          search->leftKeys(),
          search->rightKeys(),
          result.constraints);
      return result;
    }

    case NodeType::kTableWrite: {
      // A table write emits a single row-count row.
      Estimate result;
      result.cardinality = 1;
      return result;
    }

    // A `row_number` ranking keeps at most `limit` rows per partition, so its
    // output is capped at limit * the number of partitions. `rank` and
    // `dense_rank` keep every row tied at a rank within the limit, which that
    // product does not bound.
    case NodeType::kRowNumber:
    case NodeType::kTopNRowNumber: {
      ExprVector partitionKeys;
      std::optional<int32_t> limit;
      bool capsPartition = true;
      if (node->is(NodeType::kRowNumber)) {
        const auto* rowNumber = node->as<RowNumber>();
        partitionKeys = rowNumber->partitionKeys();
        limit = rowNumber->limit();
      } else {
        const auto* topN = node->as<TopNRowNumber>();
        partitionKeys = topN->partitionKeys();
        limit = topN->limit();
        capsPartition = topN->rankFunction() ==
            velox::core::TopNRowNumberNode::RankFunction::kRowNumber;
      }

      const auto& input = estimate(node->inputs()[0]);
      Estimate result = input;
      if (!limit.has_value() || !capsPartition) {
        return result;
      }
      if (partitionKeys.empty()) {
        result.maxCardinality = tighterBound(
            input.maxCardinality, static_cast<float>(limit.value()));
      }

      const std::optional<float> numPartitions = input.numGroups(partitionKeys);
      // An unknown partition count leaves the input cardinality unchanged.
      if (numPartitions.has_value()) {
        result.cardinality = maxOf(
            1.0f,
            minOf(
                input.cardinality,
                mul(numPartitions, static_cast<float>(limit.value()))));
      }
      return result;
    }

    case NodeType::kFixedPoint: {
      const auto* loop = node->as<FixedPoint>();
      const Estimate& state = estimateLoopState(*loop, loop->anchor());
      // An appending loop returns every iteration's rows, and the number of
      // iterations is unknown.
      if (loop->mode() == FixedPointMode::kAppend) {
        return {};
      }
      return state;
    }

    case NodeType::kRepeat: {
      // The number of walks depends on the graph's degrees and the hop bound,
      // which leaf statistics do not describe.
      Estimate result;
      result.cardinality = std::nullopt;
      return result;
    }

    case NodeType::kWorkingTable: {
      // An accumulated read is unknown: in an appending loop it returns every
      // iteration's rows.
      const auto* read = node->as<WorkingTable>();
      if (read->readMode() == WorkingTableReadMode::kAccumulated) {
        return {};
      }
      const Estimate* state = findLoopState(read->stateColumns().front());
      if (state == nullptr) {
        return {};
      }
      return remap(*state, read->presentedColumns(), read->outputColumns());
    }

    case NodeType::kInvariantTable: {
      const auto* read = node->as<InvariantTable>();
      NodeCP input = findLoopInput(read->name());
      if (input == nullptr) {
        return {};
      }
      return estimate(input);
    }

    // Created by physical planning, after its estimates are used.
    case NodeType::kInvariantHashJoin:
      return {};

    // Emits at most one row; a second row fails the query.
    case NodeType::kEnforceSingleRow: {
      Estimate result;
      result.cardinality = 1;
      result.constraints = estimate(node->inputs()[0]).constraints;
      return result;
    }

    case NodeType::kProject: {
      // Each output takes the estimate of its expression over the input's. A
      // predicate is true in as many rows as a filter on it would keep.
      const auto* project = node->as<Project>();
      const auto& input = estimate(node->inputs()[0]);
      Estimate result = input;
      ConstraintMap expressions = input.constraints;
      ExprEstimator estimator{expressions};
      for (auto [expr, outputColumn] :
           zip(project->exprs(), project->outputColumns())) {
        Value output = estimator.estimate(expr);
        if (output.type->isBoolean() && expr->isCall()) {
          if (const auto selectivity =
                  exprSelectivity(expressions, expr, false)) {
            output.trueFraction = selectivity->trueFraction;
            output.nullFraction = selectivity->nullFraction;
          }
        }
        result.constraints.insert_or_assign(outputColumn, std::move(output));
      }
      return result;
    }

    // Cardinality-neutral operators: pass the input's estimate through.
    case NodeType::kSort:
    case NodeType::kWindow:
    case NodeType::kInference:
    case NodeType::kPythonCall:
    case NodeType::kMarkDistinct:
    case NodeType::kAssignUniqueId:
    case NodeType::kEnforceDistinct:
    case NodeType::kObserve:
    case NodeType::kExchange: {
      const auto inputs = node->inputs();
      if (inputs.empty()) {
        return Estimate{};
      }
      return estimate(inputs[0]);
    }

    case NodeType::kGroupId: {
      // Emits each input row once per grouping set.
      const auto numSets =
          static_cast<float>(node->as<GroupId>()->groupingSets().size());
      Estimate result = estimate(node->inputs()[0]);
      result.cardinality = mul(result.cardinality, numSets);
      result.maxCardinality = mul(result.maxCardinality, numSets);
      return result;
    }

    case NodeType::kApply:
      VELOX_UNREACHABLE("Decorrelation removes every Apply before estimation");
  }
  VELOX_UNREACHABLE("EstimateProvider::compute: unhandled NodeType");
}

} // namespace facebook::axiom::optimizer

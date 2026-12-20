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

#include "axiom/optimizer/JoinFanout.h"
#include "axiom/common/Zip.h"

#include <algorithm>
#include <cstddef>
#include <utility>

#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/Filters.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {

// The rows of each side of the equi-join `leftKeys == rightKeys` that can
// match, and their joint key NDVs.
struct MatchableKeys {
  // The fraction of each side's rows that can match (see
  // `JoinFanout::matchableFraction`).
  float leftFraction{1};
  float rightFraction{1};
  // The product of each side's key NDVs, capped at its rows that can match. A
  // zero-NDV key means an empty side, so both are zero.
  float leftNdv{0};
  float rightNdv{0};
};

// Nullopt when a cardinality or key NDV is unknown before any zero-NDV key.
std::optional<MatchableKeys> matchableKeys(
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    bool nullKeysMatch,
    const ConstraintMap& constraints) {
  if (!leftCardinality.has_value() || !rightCardinality.has_value()) {
    return std::nullopt;
  }
  float jointNdvLeft{1};
  float jointNdvRight{1};
  for (auto [leftKey, rightKey] : zip(leftKeys, rightKeys)) {
    const auto leftNdv = value(constraints, leftKey).cardinality;
    const auto rightNdv = value(constraints, rightKey).cardinality;
    if (!leftNdv.has_value() || !rightNdv.has_value()) {
      return std::nullopt;
    }
    if (*leftNdv == 0 || *rightNdv == 0) {
      return MatchableKeys{};
    }
    jointNdvLeft *= *leftNdv;
    jointNdvRight *= *rightNdv;
  }
  MatchableKeys result{
      .leftFraction =
          JoinFanout::matchableFraction(leftKeys, nullKeysMatch, constraints),
      .rightFraction =
          JoinFanout::matchableFraction(rightKeys, nullKeysMatch, constraints),
  };
  result.leftNdv =
      std::min(jointNdvLeft, *leftCardinality * result.leftFraction);
  result.rightNdv =
      std::min(jointNdvRight, *rightCardinality * result.rightFraction);
  return result;
}

} // namespace

float JoinFanout::matchableFraction(
    const ExprVector& keys,
    bool nullKeysMatch,
    const ConstraintMap& constraints) {
  float fraction{1};
  if (nullKeysMatch) {
    return fraction;
  }
  for (ExprCP key : keys) {
    fraction *= 1 - value(constraints, key).nullFraction.value_or(0);
  }
  return fraction;
}

std::optional<float> JoinFanout::estimateJoinCardinality(
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    bool nullKeysMatch,
    const ConstraintMap& constraints) {
  const auto keys = matchableKeys(
      leftCardinality,
      rightCardinality,
      leftKeys,
      rightKeys,
      nullKeysMatch,
      constraints);
  if (!keys.has_value()) {
    return std::nullopt;
  }
  if (keys->leftNdv == 0 || keys->rightNdv == 0) {
    return 0;
  }
  return mul(
      *leftCardinality * keys->leftFraction,
      divide(
          *rightCardinality * keys->rightFraction,
          std::max(keys->leftNdv, keys->rightNdv)));
}

std::optional<JoinFanout::MatchedFractions> JoinFanout::matchedFractions(
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    bool nullKeysMatch,
    const ConstraintMap& constraints) {
  const auto keys = matchableKeys(
      leftCardinality,
      rightCardinality,
      leftKeys,
      rightKeys,
      nullKeysMatch,
      constraints);
  if (!keys.has_value()) {
    return std::nullopt;
  }
  const auto fraction = [](float matchable, float ownNdv, float otherNdv) {
    return ownNdv == 0 ? 0.0f : matchable * std::min(1.0f, otherNdv / ownNdv);
  };
  return MatchedFractions{
      .left = fraction(keys->leftFraction, keys->leftNdv, keys->rightNdv),
      .right = fraction(keys->rightFraction, keys->rightNdv, keys->leftNdv),
  };
}

namespace {

// The per-join-type shaping `JoinFanout::outputCardinality` documents.
std::optional<float> shapeByJoinType(
    velox::core::JoinType joinType,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> matched) {
  switch (joinType) {
    case velox::core::JoinType::kLeft:
      return maxOf(matched, leftCardinality);
    case velox::core::JoinType::kRight:
      return maxOf(matched, rightCardinality);
    case velox::core::JoinType::kFull:
      // The matched rows are output by both the left and the right join.
      return subtract(
          add(shapeByJoinType(
                  velox::core::JoinType::kLeft,
                  leftCardinality,
                  rightCardinality,
                  matched),
              shapeByJoinType(
                  velox::core::JoinType::kRight,
                  leftCardinality,
                  rightCardinality,
                  matched)),
          matched);
    case velox::core::JoinType::kLeftSemiFilter:
      return minOf(leftCardinality, matched);
    case velox::core::JoinType::kRightSemiFilter:
      return minOf(rightCardinality, matched);
    case velox::core::JoinType::kLeftSemiProject:
      // Mark-preserving: every left row is output with a boolean mark.
      return leftCardinality;
    case velox::core::JoinType::kRightSemiProject:
      return rightCardinality;
    case velox::core::JoinType::kAnti:
      return maxOf(
          0.0f, subtract(leftCardinality, minOf(leftCardinality, matched)));
    case velox::core::JoinType::kCountingLeftSemiFilter:
      // Multiset intersection emits min(count) per key, so the result cannot
      // exceed either input, nor the match count. This is a bound rather
      // than an estimate: with disjoint inputs it still reports the smaller
      // input's size.
      return minOf(minOf(leftCardinality, rightCardinality), matched);
    default:
      return matched;
  }
}

} // namespace

std::optional<float> JoinFanout::outputCardinality(
    velox::core::JoinType joinType,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> matched,
    const ExprVector& filter,
    ConstraintMap& constraints) {
  if (!filter.empty()) {
    const auto selectivity = conjunctsSelectivity(
        constraints,
        std::span<const ExprCP>{filter.data(), filter.size()},
        /*updateConstraints=*/true);
    matched = selectivity.has_value() ? mul(matched, selectivity->trueFraction)
                                      : std::nullopt;
  }
  return shapeByJoinType(joinType, leftCardinality, rightCardinality, matched);
}

} // namespace facebook::axiom::optimizer

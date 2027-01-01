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
#include <cmath>
#include <cstddef>
#include <utility>

#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/Filters.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {

// Returns the fraction of rows whose 'keys' can match: those whose keys are
// all non-NULL, or all rows if 'nullKeysMatch'. A key whose null fraction is
// unknown counts as having no NULLs.
float matchableFraction(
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

// Returns the product of the NDVs of 'keys'. Zero if any key has zero NDV,
// whatever the other keys' NDVs. Nullopt if an NDV is unknown otherwise.
std::optional<float> jointNdv(
    const ExprVector& keys,
    const ConstraintMap& constraints) {
  std::optional<float> product{1};
  for (ExprCP key : keys) {
    const std::optional<float> ndv = value(constraints, key).cardinality;
    if (ndv == 0.0f) {
      return 0;
    }
    product = mul(product, ndv);
  }
  return product;
}

} // namespace

std::optional<JoinFanout::KeyStatistics> JoinFanout::keyStatistics(
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    bool nullKeysMatch,
    const ConstraintMap& constraints,
    std::optional<float> leftRows,
    std::optional<float> rightRows) {
  KeyStatistics result{
      .leftFraction = matchableFraction(leftKeys, nullKeysMatch, constraints),
      .rightFraction = matchableFraction(rightKeys, nullKeysMatch, constraints),
  };
  const std::optional<float> leftNdv = jointNdv(leftKeys, constraints);
  const std::optional<float> rightNdv = jointNdv(rightKeys, constraints);
  if (leftNdv == 0.0f || rightNdv == 0.0f) {
    return result;
  }
  if (!leftNdv.has_value() || !rightNdv.has_value()) {
    return std::nullopt;
  }
  const auto capAtRows =
      [](float ndv, std::optional<float> rows, float fraction) {
        return rows.has_value() ? std::min(ndv, *rows * fraction) : ndv;
      };
  result.leftNdv = capAtRows(*leftNdv, leftRows, result.leftFraction);
  result.rightNdv = capAtRows(*rightNdv, rightRows, result.rightFraction);
  return result;
}

float JoinFanout::selectivity(const KeyStatistics& keys) {
  if (keys.leftNdv == 0 || keys.rightNdv == 0) {
    return 0;
  }
  return keys.leftFraction * keys.rightFraction /
      std::max(keys.leftNdv, keys.rightNdv);
}

std::optional<float> JoinFanout::matchedPairs(
    const KeyStatistics& keys,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality) {
  if (!leftCardinality.has_value() || !rightCardinality.has_value()) {
    return std::nullopt;
  }
  if (keys.leftNdv == 0 || keys.rightNdv == 0) {
    return 0;
  }
  return mul(
      *leftCardinality * keys.leftFraction,
      divide(
          *rightCardinality * keys.rightFraction,
          std::max(keys.leftNdv, keys.rightNdv)));
}

std::optional<float> JoinFanout::estimateJoinCardinality(
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    bool nullKeysMatch,
    const ConstraintMap& constraints) {
  if (!leftCardinality.has_value() || !rightCardinality.has_value()) {
    return std::nullopt;
  }
  const std::optional<KeyStatistics> keys = keyStatistics(
      leftKeys,
      rightKeys,
      nullKeysMatch,
      constraints,
      leftCardinality,
      rightCardinality);
  if (!keys.has_value()) {
    return std::nullopt;
  }
  return matchedPairs(*keys, leftCardinality, rightCardinality);
}

JoinFanout::MatchedFractions JoinFanout::matchedFractions(
    const KeyStatistics& keys) {
  const auto fraction = [](float matchable, float ownNdv, float otherNdv) {
    return ownNdv == 0 ? 0.0f : matchable * std::min(1.0f, otherNdv / ownNdv);
  };
  return MatchedFractions{
      .left = fraction(keys.leftFraction, keys.leftNdv, keys.rightNdv),
      .right = fraction(keys.rightFraction, keys.rightNdv, keys.leftNdv),
  };
}

namespace {

// Returns the rows a semi filter join outputs from its side of 'cardinality'
// rows. A 'matchedFraction' of them match, each output once however many of
// the 'matchedPairs' it is in, so there are at most 'matchedPairs' of them. A
// row stays if a filter that keeps a 'filterFraction' of the pairs,
// independently, keeps any of its pairs.
std::optional<float> semiRows(
    std::optional<float> cardinality,
    float matchedFraction,
    std::optional<float> matchedPairs,
    std::optional<double> filterFraction) {
  if (!filterFraction.has_value()) {
    return std::nullopt;
  }
  const std::optional<float> rows =
      minOf(mul(cardinality, matchedFraction), matchedPairs);
  if (!rows.has_value() || *rows == 0) {
    return rows;
  }
  const double pairsPerRow = *matchedPairs / *rows;
  return *rows * (1 - std::pow(1 - *filterFraction, pairsPerRow));
}

// The rows of one side a semi filter join and an anti join output.
struct SideRows {
  std::optional<float> semi;
  std::optional<float> anti;
};

// Returns the rows of one side, of 'cardinality' rows, a semi filter join and
// an anti join output. A 'matchableFraction' of the side's rows have keys that
// can match and a 'matchedFraction' match. The other side has
// 'otherCardinality' rows, an 'otherMatchableFraction' of which have keys that
// can match. A null-aware anti join outputs only rows with non-NULL keys, and
// only if the other side has no NULL key. That has probability at least 1 minus
// the other side's expected number of NULL keys, which is exact when at most
// one can be NULL, as after a grouping on the keys.
SideRows sideRows(
    std::optional<float> cardinality,
    float matchableFraction,
    float matchedFraction,
    std::optional<float> otherCardinality,
    float otherMatchableFraction,
    std::optional<float> matchedPairs,
    std::optional<double> filterFraction,
    bool nullAware) {
  SideRows rows{
      .semi =
          semiRows(cardinality, matchedFraction, matchedPairs, filterFraction),
  };
  if (!nullAware) {
    rows.anti = subtract(cardinality, rows.semi);
    return rows;
  }
  const std::optional<float> otherNullKeys =
      mul(otherCardinality, 1 - otherMatchableFraction);
  rows.anti =
      mul(subtract(mul(cardinality, matchableFraction), rows.semi),
          maxOf(0.0f, subtract(1.0f, otherNullKeys)));
  return rows;
}

// The rows of each side a semi filter join and an anti join output, for the
// sides a join type reads. Unset for a side it does not read.
struct SemiAndAntiRows {
  SideRows left;
  SideRows right;
};

// Returns whether a join of 'joinType' outputs rows by their semi filter or
// anti join rows from its left side, and from its right side.
std::pair<bool, bool> readsSideRows(velox::core::JoinType joinType) {
  using velox::core::JoinType;
  switch (joinType) {
    case JoinType::kLeftSemiFilter:
    case JoinType::kLeftSemiProject:
    case JoinType::kAnti:
      return {true, false};
    case JoinType::kRightSemiFilter:
    case JoinType::kRightSemiProject:
    case JoinType::kRightAnti:
      return {false, true};
    case JoinType::kCountingLeftSemiFilter:
    case JoinType::kCountingAnti:
      return {true, true};
    default:
      return {false, false};
  }
}

// Returns the rows of each side a semi filter join and an anti join output, the
// anti join null-aware if 'nullAware', for the sides 'joinType' reads.
SemiAndAntiRows semiAndAntiRows(
    velox::core::JoinType joinType,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> matchedPairs,
    const std::optional<JoinFanout::KeyStatistics>& keys,
    bool nullAware,
    std::optional<double> filterFraction) {
  const auto [readsLeft, readsRight] = readsSideRows(joinType);
  if (!keys.has_value() || !(readsLeft || readsRight)) {
    return {};
  }
  const JoinFanout::MatchedFractions matched =
      JoinFanout::matchedFractions(*keys);
  SemiAndAntiRows rows;
  if (readsLeft) {
    rows.left = sideRows(
        leftCardinality,
        keys->leftFraction,
        matched.left,
        rightCardinality,
        keys->rightFraction,
        matchedPairs,
        filterFraction,
        nullAware);
  }
  if (readsRight) {
    rows.right = sideRows(
        rightCardinality,
        keys->rightFraction,
        matched.right,
        leftCardinality,
        keys->leftFraction,
        matchedPairs,
        filterFraction,
        nullAware);
  }
  return rows;
}

// The per-join-type shaping `JoinFanout::outputCardinality` documents.
// 'keptPairs' are the matched pairs the filter keeps.
std::optional<float> shapeByJoinType(
    velox::core::JoinType joinType,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> keptPairs,
    const SemiAndAntiRows& rows) {
  switch (joinType) {
    case velox::core::JoinType::kLeft:
      return maxOf(keptPairs, leftCardinality);
    case velox::core::JoinType::kRight:
      return maxOf(keptPairs, rightCardinality);
    case velox::core::JoinType::kFull:
      // The kept pairs are output by both the left and the right join.
      return subtract(
          add(maxOf(keptPairs, leftCardinality),
              maxOf(keptPairs, rightCardinality)),
          keptPairs);
    case velox::core::JoinType::kLeftSemiFilter:
      return rows.left.semi;
    case velox::core::JoinType::kRightSemiFilter:
      return rows.right.semi;
    case velox::core::JoinType::kLeftSemiProject:
      // Mark-preserving: every left row is output with a boolean mark.
      return leftCardinality;
    case velox::core::JoinType::kRightSemiProject:
      return rightCardinality;
    case velox::core::JoinType::kAnti:
      return rows.left.anti;
    case velox::core::JoinType::kRightAnti:
      return rows.right.anti;
    case velox::core::JoinType::kCountingLeftSemiFilter:
      return minOf(rows.left.semi, rows.right.semi);
    case velox::core::JoinType::kCountingAnti:
      return subtract(leftCardinality, minOf(rows.left.semi, rows.right.semi));
    default:
      return keptPairs;
  }
}

// Returns the fraction of matched pairs 'filter' keeps, refining 'constraints'
// as a `Filter` node does. 1 for no filter.
std::optional<double> estimateFilterFraction(
    const ExprVector& filter,
    ConstraintMap& constraints) {
  if (filter.empty()) {
    return 1;
  }
  const auto selectivity = conjunctsSelectivity(
      constraints,
      std::span<const ExprCP>{filter.data(), filter.size()},
      /*updateConstraints=*/true);
  return selectivity.has_value() ? std::optional{selectivity->trueFraction}
                                 : std::nullopt;
}

// Sets the true and null fractions of 'markColumn', the mark of a semi project
// join that outputs its side's 'cardinality' rows, of which 'rows' are output
// by the semi filter join and the anti join.
void setMarkFractions(
    ColumnCP markColumn,
    std::optional<float> cardinality,
    const SideRows& rows,
    ConstraintMap& constraints) {
  const std::optional<float> trueFraction = divide(rows.semi, cardinality);
  const std::optional<float> falseFraction = divide(rows.anti, cardinality);
  Value mark = value(constraints, markColumn);
  mark.trueFraction = trueFraction;
  mark.nullFraction =
      maxOf(0.0f, subtract(1.0f, add(trueFraction, falseFraction)));
  constraints.insert_or_assign(markColumn, std::move(mark));
}

} // namespace

std::optional<float> JoinFanout::outputCardinality(
    velox::core::JoinType joinType,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality,
    std::optional<float> matchedPairs,
    const std::optional<KeyStatistics>& keys,
    bool nullAware,
    const ExprVector& filter,
    ColumnCP markColumn,
    ConstraintMap& constraints) {
  const std::optional<double> filterFraction =
      estimateFilterFraction(filter, constraints);
  const SemiAndAntiRows rows = semiAndAntiRows(
      joinType,
      leftCardinality,
      rightCardinality,
      matchedPairs,
      keys,
      nullAware,
      filterFraction);
  if (markColumn != nullptr) {
    const bool marksLeft = joinType == velox::core::JoinType::kLeftSemiProject;
    setMarkFractions(
        markColumn,
        marksLeft ? leftCardinality : rightCardinality,
        marksLeft ? rows.left : rows.right,
        constraints);
  }
  return shapeByJoinType(
      joinType,
      leftCardinality,
      rightCardinality,
      filterFraction.has_value() ? mul(matchedPairs, *filterFraction)
                                 : std::nullopt,
      rows);
}

} // namespace facebook::axiom::optimizer

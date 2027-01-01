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

#include "axiom/optimizer/Filters.h"
#include "velox/core/PlanNode.h"

namespace facebook::axiom::optimizer {

/// Cardinality estimator for equi-joins.
class JoinFanout {
 public:
  /// Statistics of the keys of an equi-join, for each side. A key tuple can
  /// match when its keys are all non-NULL, or always if NULL keys match. The
  /// joint key NDV of a side is the number of distinct key tuples (NDV is the
  /// number of distinct values) among its rows that can match.
  struct KeyStatistics {
    /// The fraction of each side's rows whose key tuple can match.
    float leftFraction{1};
    float rightFraction{1};
    /// The joint key NDV of each side. Zero for both sides when a key has no
    /// values.
    float leftNdv{0};
    float rightNdv{0};
  };

  /// Returns the `KeyStatistics` of the equi-join `leftKeys == rightKeys`. A
  /// key whose null fraction is unknown counts as having no NULLs. A side's
  /// joint key NDV is the product of its per-key NDVs. When the side's row
  /// count, 'leftRows' or 'rightRows', is known, the NDV is at most its rows
  /// that can match. Each key's NDV and null fraction are read from
  /// 'constraints'. Returns nullopt if a key's NDV is unknown and no key has
  /// zero NDV.
  static std::optional<KeyStatistics> keyStatistics(
      const ExprVector& leftKeys,
      const ExprVector& rightKeys,
      bool nullKeysMatch,
      const ConstraintMap& constraints,
      std::optional<float> leftRows,
      std::optional<float> rightRows);

  /// Returns the fraction of the cross product of the two sides that matches:
  /// each side's fraction that can match, over the larger joint key NDV. Zero
  /// if a joint key NDV is zero.
  static float selectivity(const KeyStatistics& keys);

  /// Returns the number of row pairs of 'leftCardinality' left rows and
  /// 'rightCardinality' right rows with statistics 'keys' that match: the
  /// cross product times `selectivity`. It does not overflow when the cross
  /// product does. Returns nullopt if a cardinality is unknown.
  static std::optional<float> matchedPairs(
      const KeyStatistics& keys,
      std::optional<float> leftCardinality,
      std::optional<float> rightCardinality);

  /// Returns the `matchedPairs` of the equi-join `leftKeys == rightKeys` of
  /// 'leftCardinality' left rows against 'rightCardinality' right rows, with
  /// the `keyStatistics` of the keys. Swapping the two sides yields the same
  /// result. Returns nullopt if a cardinality is unknown, or if a key's NDV is
  /// unknown and no key has zero NDV.
  static std::optional<float> estimateJoinCardinality(
      std::optional<float> leftCardinality,
      std::optional<float> rightCardinality,
      const ExprVector& leftKeys,
      const ExprVector& rightKeys,
      bool nullKeysMatch,
      const ConstraintMap& constraints);

  /// The fraction of each side's rows that match a row of the other side.
  struct MatchedFractions {
    float left{0};
    float right{0};
  };

  /// Returns the fraction of each side's rows that match a row of the other
  /// side. Assumes the side with fewer distinct key tuples has each of them on
  /// the other side. A side's matched fraction is its fraction that can match
  /// times min(1, the other side's joint key NDV / its own).
  static MatchedFractions matchedFractions(const KeyStatistics& keys);

  /// Returns the output cardinality of a join of 'joinType'. Before 'filter',
  /// its match condition admits 'matchedPairs' row pairs, and its keys have
  /// statistics 'keys'. The filter is part of the match condition. It keeps a
  /// fraction s of the pairs, each independently. The type then decides the
  /// output:
  ///   - inner: the pairs the filter keeps.
  ///   - left / right: those pairs, and at least one row per left / right row.
  ///   - full: the left join's rows plus the right join's, minus the pairs
  ///     both include.
  ///   - left/right semi filter: the left / right rows with a pair the filter
  ///     keeps. Before the filter, these are the side's matched fraction of
  ///     its rows, at most 'matchedPairs'. A row with k pairs stays with
  ///     probability 1 - (1 - s)^k.
  ///   - left/right semi project: every left / right row, with a mark: true
  ///     on the rows the semi filter join outputs, false on the rows the anti
  ///     join outputs, and NULL on the rest.
  ///   - right anti: right rows the right semi filter join does not output.
  ///   - anti: left rows the left semi filter join does not output. If
  ///     'nullAware', only rows with non-NULL keys, and only if the right
  ///     side has no NULL key. That has probability at least 1 minus the right
  ///     side's expected number of NULL keys, which is the estimate.
  ///   - counting left semi filter: for each key, as many rows as the side
  ///     with fewer. Assuming each side has equally many rows per key, that is
  ///     the smaller of the two sides' semi filter join rows.
  ///   - counting anti: left rows the counting left semi filter join does not
  ///     output.
  ///
  /// 'leftCardinality', 'rightCardinality' and 'keys' are in the order
  /// 'joinType' names the operands. Refines 'constraints' by the filter, as a
  /// `Filter` node does. Sets the true and null fractions of 'markColumn', the
  /// mark of a semi project join; 'markColumn' is null for other join types.
  /// Unknown inputs propagate to nullopt. Unknown 'keys' make only semi, anti
  /// and counting results unknown.
  static std::optional<float> outputCardinality(
      velox::core::JoinType joinType,
      std::optional<float> leftCardinality,
      std::optional<float> rightCardinality,
      std::optional<float> matchedPairs,
      const std::optional<KeyStatistics>& keys,
      bool nullAware,
      const ExprVector& filter,
      ColumnCP markColumn,
      ConstraintMap& constraints);
};

} // namespace facebook::axiom::optimizer

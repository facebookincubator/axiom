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

namespace facebook::axiom::optimizer {

/// Propagates column constraints across a join into a constraint map keyed by
/// `expr->id()`.
struct JoinConstraints {
  /// Refines the keys of an inner join for a 'constraints' map that holds only
  /// refined columns: seeds each key with its current `Value`, then makes both
  /// keys of each pair non-null and applies the selectivity of their equality.
  /// Other join types leave 'constraints' unchanged.
  static void refineInnerKeys(
      velox::core::JoinType joinType,
      const ExprVector& left,
      const ExprVector& right,
      ConstraintMap& constraints);
};

} // namespace facebook::axiom::optimizer

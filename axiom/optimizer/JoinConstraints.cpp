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

#include "axiom/optimizer/JoinConstraints.h"

#include <cstddef>

namespace facebook::axiom::optimizer {

namespace {

// Updates the constraints of one inner join key pair. Both keys must already
// be in 'constraints'. Sets nullable=false, nullFraction=0, and applies
// columnComparisonSelectivity to both sides.
void updateKeyInner(ExprCP left, ExprCP right, ConstraintMap& constraints) {
  Value leftValue = value(constraints, left);
  leftValue.nullable = false;
  leftValue.nullFraction = 0.0f;
  Value rightValue = value(constraints, right);
  rightValue.nullable = false;
  rightValue.nullFraction = 0.0f;

  ConstraintMap tempConstraints;
  columnComparisonSelectivity(
      left,
      right,
      leftValue,
      rightValue,
      queryCtx()->functionNames().equality,
      true,
      tempConstraints);

  if (tempConstraints.contains(left)) {
    constraints.insert_or_assign(left, tempConstraints.at(left));
  }
  if (tempConstraints.contains(right)) {
    constraints.insert_or_assign(right, tempConstraints.at(right));
  }
}

} // namespace

void JoinConstraints::refineInnerKeys(
    velox::core::JoinType joinType,
    const ExprVector& left,
    const ExprVector& right,
    ConstraintMap& constraints) {
  if (joinType != velox::core::JoinType::kInner) {
    return;
  }
  for (const ExprVector* keys : {&left, &right}) {
    for (ExprCP key : *keys) {
      constraints.try_emplace(key, value(constraints, key));
    }
  }
  VELOX_CHECK_EQ(
      left.size(), right.size(), "Join key vectors must have same size");

  for (size_t i = 0; i < left.size(); ++i) {
    updateKeyInner(left[i], right[i], constraints);
  }
}

} // namespace facebook::axiom::optimizer

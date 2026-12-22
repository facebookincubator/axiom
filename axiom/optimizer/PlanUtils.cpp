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

#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {
template <typename T>
int64_t integerValueInner(const velox::Variant* variant) {
  return variant->value<T>();
}
} // namespace

int64_t integerValue(const velox::Variant* variant) {
  VELOX_CHECK(!variant->isNull(), "Variant must be non-null");
  switch (variant->kind()) {
    case velox::TypeKind::TINYINT:
      return integerValueInner<int8_t>(variant);
    case velox::TypeKind::SMALLINT:
      return integerValueInner<int16_t>(variant);
    case velox::TypeKind::INTEGER:
      return integerValueInner<int32_t>(variant);
    case velox::TypeKind::BIGINT:
      return integerValueInner<int64_t>(variant);
    default:
      VELOX_FAIL();
  }
}

bool isSpecialForm(
    const logical_plan::ExprPtr& expr,
    logical_plan::SpecialForm form) {
  return expr->isSpecialForm() &&
      expr->as<logical_plan::SpecialFormExpr>()->form() == form;
}

std::string orderByToString(
    const ExprVector& orderKeys,
    const OrderTypeVector& orderTypes) {
  std::stringstream out;
  for (auto i = 0; i < orderKeys.size(); ++i) {
    if (i > 0) {
      out << ", ";
    }
    out << orderKeys[i]->toString() << " "
        << OrderTypeName::toName(orderTypes[i]);
  }
  return out.str();
}

} // namespace facebook::axiom::optimizer

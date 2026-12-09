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

#include "axiom/logical_plan/ExprApi.h"

namespace axiom::sql::presto {

/// Presto's names for the StandardFunctions.
class PrestoStandardFunctions {
 public:
  static const facebook::axiom::logical_plan::StandardFunctionNames& names() {
    using facebook::axiom::logical_plan::StandardFunction;
    static const facebook::axiom::logical_plan::StandardFunctionNames kNames{
        {StandardFunction::kPlus, "plus"},
        {StandardFunction::kMinus, "minus"},
        {StandardFunction::kMultiply, "multiply"},
        {StandardFunction::kDivide, "divide"},
        {StandardFunction::kModulus, "mod"},
        {StandardFunction::kEqual, "eq"},
        {StandardFunction::kNotEqual, "neq"},
        {StandardFunction::kLessThan, "lt"},
        {StandardFunction::kLessThanOrEqual, "lte"},
        {StandardFunction::kGreaterThan, "gt"},
        {StandardFunction::kGreaterThanOrEqual, "gte"},
        {StandardFunction::kNot, "not"},
        {StandardFunction::kIsNull, "is_null"},
    };
    return kNames;
  }
};

} // namespace axiom::sql::presto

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

#include "axiom/optimizer/UnionConstraints.h"

#include <algorithm>
#include <functional>
#include <vector>

#include "axiom/optimizer/EstimateMath.h"

namespace facebook::axiom::optimizer {

namespace {
// The widest of the inputs' 'field' bounds, where 'widens(candidate, bound)'
// is true when 'candidate' lies outside 'bound'. An input with an unknown bound
// leaves the result unknown.
template <typename Widens>
VariantCP widestBound(
    std::span<const Value* const> inputs,
    VariantCP Value::* field,
    Widens widens) {
  VariantCP result = nullptr;
  for (const Value* input : inputs) {
    VariantCP candidate = input->*field;
    if (candidate == nullptr) {
      return nullptr;
    }
    if (result == nullptr || widens(*candidate, *result)) {
      result = candidate;
    }
  }
  return result;
}
// Distinct values of an integer range covered by union inputs.
struct CoveredRange {
  VariantCP min;
  VariantCP max;
  float ndv;
};

// The NDV of 'range' per value of its span, at most one.
float density(TypeCP type, VariantCP min, VariantCP max, float ndv) {
  const std::optional<float> span = rangeCardinality(type, min, max);
  return span.has_value() && *span > 0 ? std::min(1.0f, ndv / *span) : 1.0f;
}

// The NDV of a union's output column; see `UnionConstraints::combine`.
std::optional<float> unionNdv(
    TypeCP type,
    std::span<const Value* const> inputs) {
  std::vector<CoveredRange> covered;
  float rangeless = 0;
  for (const Value* input : inputs) {
    // A wide conditional can spend most of planning combining the ranges
    // of its result expressions.
    if (auto* context = queryCtx()) {
      context->checkpoint();
    }
    if (!input->cardinality.has_value()) {
      return std::nullopt;
    }
    const float ndv = *input->cardinality;
    if (!rangeCardinality(type, input->min, input->max).has_value()) {
      rangeless += ndv;
      continue;
    }
    const float inputDensity = density(type, input->min, input->max, ndv);
    CoveredRange merged{input->min, input->max, ndv};
    float largest = ndv;
    float sum = ndv;
    float shared = 0;
    std::vector<CoveredRange> rest;
    for (const CoveredRange& range : covered) {
      if (*range.max < *input->min || *input->max < *range.min) {
        rest.push_back(range);
        continue;
      }
      VariantCP overlapMin = *range.min < *input->min ? input->min : range.min;
      VariantCP overlapMax = *input->max < *range.max ? input->max : range.max;
      shared += rangeCardinality(type, overlapMin, overlapMax).value_or(0) *
          density(type, range.min, range.max, range.ndv) * inputDensity;
      merged.min = *range.min < *merged.min ? range.min : merged.min;
      merged.max = *merged.max < *range.max ? range.max : merged.max;
      largest = std::max(largest, range.ndv);
      sum += range.ndv;
    }
    merged.ndv = std::clamp(sum - shared, largest, sum);
    rest.push_back(merged);
    covered = std::move(rest);
  }
  float total = rangeless;
  for (const CoveredRange& range : covered) {
    total += range.ndv;
  }
  return total;
}

// Returns the statistics of each child of 'type' across 'inputs' (see
// `UnionConstraints::combine`), or nullptr if 'type' has no children or there
// are no inputs.
const Value* const* combineChildren(
    TypeCP type,
    std::span<const Value* const> inputs,
    std::span<const std::optional<float>> cardinalities) {
  const uint32_t numChildren = type->size();
  if (numChildren == 0 || inputs.empty()) {
    return nullptr;
  }
  const std::vector<std::optional<float>> unknownCounts(inputs.size());
  const std::span<const std::optional<float>> weights =
      type->isRow() ? cardinalities : unknownCounts;

  std::vector<Value> combined;
  combined.reserve(numChildren);
  std::vector<const Value*> children(numChildren, nullptr);
  std::vector<const Value*> inputChildren(inputs.size());
  for (uint32_t i = 0; i < numChildren; ++i) {
    bool known = true;
    for (size_t j = 0; j < inputs.size() && known; ++j) {
      inputChildren[j] = inputs[j]->child(i);
      known = inputChildren[j] != nullptr;
    }
    if (known) {
      combined.push_back(UnionConstraints::combine(inputChildren, weights));
      children[i] = &combined.back();
    }
  }
  return Value::makeChildren(type, children);
}

// Returns the average of 'field' over 'inputs' weighted by 'cardinalities'.
// With an unknown weight, returns the inputs' common value if they all have the
// same one, and unknown otherwise. Unknown if any input's value is.
std::optional<float> weightedAverage(
    std::span<const Value* const> inputs,
    std::optional<float> Value::* field,
    std::span<const std::optional<float>> cardinalities) {
  std::optional<float> totalRows{0.0f};
  std::optional<float> weighted{0.0f};
  for (size_t i = 0; i < inputs.size(); ++i) {
    const std::optional<float>& value = inputs[i]->*field;
    if (!value.has_value()) {
      return std::nullopt;
    }
    totalRows = add(totalRows, cardinalities[i]);
    weighted = add(weighted, mul(value, cardinalities[i]));
  }
  if (totalRows.has_value()) {
    return divide(weighted, totalRows);
  }
  const std::optional<float>& first = inputs[0]->*field;
  for (const Value* input : inputs) {
    if (input->*field != first) {
      return std::nullopt;
    }
  }
  return first;
}

} // namespace

Value UnionConstraints::combine(
    std::span<const Value* const> inputs,
    std::span<const std::optional<float>> cardinalities) {
  VELOX_CHECK_GT(inputs.size(), 0);
  VELOX_CHECK_EQ(inputs.size(), cardinalities.size());

  Value combined = *inputs[0];

  combined.nullable = std::ranges::any_of(
      inputs, [](const Value* input) { return input->nullable; });
  combined.nullFraction =
      weightedAverage(inputs, &Value::nullFraction, cardinalities);
  combined.trueFraction =
      weightedAverage(inputs, &Value::trueFraction, cardinalities);
  combined.avgSizeInBytes =
      weightedAverage(inputs, &Value::avgSizeInBytes, cardinalities);

  // An all-null input has no values, so it adds nothing to the rest.
  std::vector<const Value*> withValues;
  std::vector<std::optional<float>> withValuesCounts;
  for (size_t i = 0; i < inputs.size(); ++i) {
    if (inputs[i]->nullFraction != 1.0f) {
      withValues.push_back(inputs[i]);
      withValuesCounts.push_back(cardinalities[i]);
    }
  }
  combined.min = widestBound(withValues, &Value::min, std::less<>());
  // std::greater needs operator>, which Variant lacks, so the max swaps the
  // arguments of operator<.
  combined.max =
      widestBound(withValues, &Value::max, [](const auto& a, const auto& b) {
        return b < a;
      });
  combined.cardinality = unionNdv(combined.type, withValues);
  combined.children =
      combineChildren(combined.type, withValues, withValuesCounts);
  return combined;
}

} // namespace facebook::axiom::optimizer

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

#include "axiom/optimizer/SelectivityEngine.h"

#include <algorithm>
#include <limits>

#include "velox/type/Filter.h"

namespace facebook::axiom::optimizer {
namespace {

using velox::common::BigintRange;
using velox::common::BigintValuesUsingBitmask;
using velox::common::BigintValuesUsingHashTable;
using velox::common::BytesRange;
using velox::common::BytesValues;
using velox::common::FilterKind;
using velox::common::NegatedBigintRange;
using velox::common::NegatedBigintValuesUsingBitmask;
using velox::common::NegatedBigintValuesUsingHashTable;
using velox::common::NegatedBytesRange;
using velox::common::NegatedBytesValues;

template <typename T>
VariantCP registerIntegerBound(int64_t value) {
  VELOX_CHECK_GE(value, static_cast<int64_t>(std::numeric_limits<T>::min()));
  VELOX_CHECK_LE(value, static_cast<int64_t>(std::numeric_limits<T>::max()));
  return registerVariant(velox::Variant::create<T>(static_cast<T>(value)));
}

VariantCP registerIntegerBound(velox::TypeKind kind, int64_t value) {
  switch (kind) {
    case velox::TypeKind::TINYINT:
      return registerIntegerBound<int8_t>(value);
    case velox::TypeKind::SMALLINT:
      return registerIntegerBound<int16_t>(value);
    case velox::TypeKind::INTEGER:
      return registerIntegerBound<int32_t>(value);
    case velox::TypeKind::BIGINT:
      return registerIntegerBound<int64_t>(value);
    default:
      VELOX_UNREACHABLE();
  }
}

// Selectivity and refined Value of a filter that rules out every row. 'lower'
// and 'upper' are the filter's own bounds, null for unbounded.
Selectivity excludedFilter(
    const Value& value,
    VariantCP lower,
    VariantCP upper,
    Value& refined) {
  refined = detail::refineExcluded(value, lower, upper);
  return Selectivity::likelyZero(
      value.cardinality, value.nullFraction.value_or(0));
}

// Selectivity and refined Value of 'range' over a column.
std::optional<Selectivity> rangeFilter(
    const Value& value,
    const detail::RangeConstraints& range,
    Value& refined) {
  if (detail::computeEffectiveBounds(value, range).empty()) {
    return excludedFilter(value, range.lower, range.upper, refined);
  }

  auto selectivity = detail::rangeSelectivity(value, range);
  refined = value;
  if (selectivity.has_value() && value.cardinality.has_value()) {
    // Undo null scaling to get the fraction of distinct values retained.
    const double nullFraction = value.nullFraction.value_or(0);
    const double baseTrueFraction = (nullFraction < 1.0)
        ? selectivity->trueFraction / (1.0 - nullFraction)
        : selectivity->trueFraction;
    refined = detail::refineRange(
        value, range.lower, range.upper, *value.cardinality * baseTrueFraction);
  }
  return selectivity;
}

bool isWithinBounds(const Value& value, VariantCP candidate) {
  return detail::EffectiveBounds{.lower = value.min, .upper = value.max}.admits(
      *candidate);
}

// Estimates a point or IN-list filter from NDV after removing values outside
// the column's known range.
std::optional<Selectivity> pointsFilter(
    const Value& value,
    const std::vector<VariantCP>& points,
    Value& refined) {
  VariantCP lower{nullptr};
  VariantCP upper{nullptr};
  double numValues{0};
  for (auto* candidate : points) {
    if (!isWithinBounds(value, candidate)) {
      continue;
    }
    lower = lower == nullptr || *candidate < *lower ? candidate : lower;
    upper = upper == nullptr || *upper < *candidate ? candidate : upper;
    ++numValues;
  }

  if (numValues == 0) {
    VariantCP smallest{nullptr};
    VariantCP largest{nullptr};
    for (auto* point : points) {
      smallest = smallest == nullptr || *point < *smallest ? point : smallest;
      largest = largest == nullptr || *largest < *point ? point : largest;
    }
    return excludedFilter(value, smallest, largest, refined);
  }

  auto selectivity = detail::inListSelectivity(value, numValues);
  refined = detail::refineRange(value, lower, upper, numValues);
  return selectivity;
}

std::vector<VariantCP> integerPoints(
    velox::TypeKind kind,
    const std::vector<int64_t>& values) {
  std::vector<VariantCP> points;
  points.reserve(values.size());
  for (const auto value : values) {
    points.push_back(registerIntegerBound(kind, value));
  }
  return points;
}

// Registers a string bound or point with the column's kind, so it compares with
// the column's min and max.
VariantCP bytesPoint(velox::TypeKind kind, const std::string& value) {
  return registerVariant(
      kind == velox::TypeKind::VARBINARY ? velox::Variant::binary(value)
                                         : velox::Variant(value));
}

// Estimates a REAL or DOUBLE range filter.
template <typename T>
std::optional<Selectivity> floatingPointRangeFilter(
    const velox::common::Filter& filter,
    const Value& value,
    Value& refined) {
  const auto& range =
      static_cast<const velox::common::FloatingPointRange<T>&>(filter);
  return rangeFilter(
      value,
      {
          .lower = range.lowerUnbounded()
              ? nullptr
              : registerVariant(velox::Variant::create<T>(range.lower())),
          .upper = range.upperUnbounded()
              ? nullptr
              : registerVariant(velox::Variant::create<T>(range.upper())),
          .lowerExclusive = range.lowerExclusive(),
          .upperExclusive = range.upperExclusive(),
      },
      refined);
}

// Selectivity of a negated filter: the non-null rows its positive form rejects,
// plus the null rows when the filter passes nulls. The refined value keeps the
// column's statistics with the null share of the passing rows.
template <typename NegatedFilter>
std::optional<Selectivity> negatedFilter(
    const velox::common::Filter& filter,
    const Value& value,
    Value& refined) {
  Value positiveRefined{value};
  const auto positiveSelectivity = commonFilterSelectivity(
      *static_cast<const NegatedFilter&>(filter).getNonNegated(),
      value,
      positiveRefined);
  if (!positiveSelectivity.has_value()) {
    return std::nullopt;
  }

  const bool nullAllowed = filter.testNull();
  const double nullFraction = value.nullFraction.value_or(0);
  // Negating a filter that keeps every non-null row rules those rows out.
  const bool excludesNonNull =
      positiveSelectivity->trueFraction >= 1.0 - nullFraction;
  if (excludesNonNull && !nullAllowed) {
    return excludedFilter(value, nullptr, nullptr, refined);
  }
  const double nonNullTrue = excludesNonNull
      ? Selectivity::likelyZero(value.cardinality, nullFraction).trueFraction
      : 1.0 - nullFraction - positiveSelectivity->trueFraction;
  const double trueFraction = nonNullTrue + (nullAllowed ? nullFraction : 0.0);
  refined = value;
  if (nullAllowed && trueFraction > 0) {
    refined.nullFraction = nullFraction / trueFraction;
  } else {
    refined.nullFraction = 0;
    refined.nullable = false;
  }
  return Selectivity{trueFraction, 0.0};
}

} // namespace

std::optional<Selectivity> commonFilterSelectivity(
    const velox::common::Filter& filter,
    const Value& value,
    Value& refined) {
  refined = value;
  const double nullFraction = value.nullFraction.value_or(0);
  const auto kind = value.type->kind();

  if (!value.type->isPrimitiveType()) {
    switch (filter.kind()) {
      case FilterKind::kAlwaysTrue:
      case FilterKind::kAlwaysFalse:
      case FilterKind::kIsNull:
      case FilterKind::kIsNotNull:
        break;
      default:
        return Selectivity::noRange(nullFraction);
    }
  }

  switch (filter.kind()) {
    case FilterKind::kAlwaysTrue:
      return Selectivity{1.0, 0.0};

    case FilterKind::kAlwaysFalse:
      return excludedFilter(value, nullptr, nullptr, refined);

    case FilterKind::kIsNull:
      refined = detail::refineNullTest(value, /*isNull=*/true);
      return detail::nullTestSelectivity(value, /*isNull=*/true);

    case FilterKind::kIsNotNull:
      refined = detail::refineNullTest(value, /*isNull=*/false);
      return detail::nullTestSelectivity(value, /*isNull=*/false);

    case FilterKind::kBigintRange: {
      const auto& range = static_cast<const BigintRange&>(filter);
      return rangeFilter(
          value,
          {
              .lower = range.lowerUnbounded()
                  ? nullptr
                  : registerIntegerBound(kind, range.lower()),
              .upper = range.upperUnbounded()
                  ? nullptr
                  : registerIntegerBound(kind, range.upper()),
          },
          refined);
    }

    case FilterKind::kDoubleRange:
      return floatingPointRangeFilter<double>(filter, value, refined);

    case FilterKind::kFloatRange:
      return floatingPointRangeFilter<float>(filter, value, refined);

    case FilterKind::kBytesRange: {
      const auto& range = static_cast<const BytesRange&>(filter);
      return rangeFilter(
          value,
          {
              .lower = range.lowerUnbounded() ? nullptr
                                              : bytesPoint(kind, range.lower()),
              .upper = range.upperUnbounded() ? nullptr
                                              : bytesPoint(kind, range.upper()),
              .lowerExclusive = range.lowerExclusive(),
              .upperExclusive = range.upperExclusive(),
          },
          refined);
    }

    case FilterKind::kBigintValuesUsingHashTable:
      return pointsFilter(
          value,
          integerPoints(
              kind,
              static_cast<const BigintValuesUsingHashTable&>(filter).values()),
          refined);

    case FilterKind::kBigintValuesUsingBitmask:
      return pointsFilter(
          value,
          integerPoints(
              kind,
              static_cast<const BigintValuesUsingBitmask&>(filter).values()),
          refined);

    case FilterKind::kBytesValues: {
      std::vector<VariantCP> points;
      for (const auto& point :
           static_cast<const BytesValues&>(filter).values()) {
        points.push_back(bytesPoint(kind, point));
      }
      return pointsFilter(value, points, refined);
    }

    case FilterKind::kNegatedBigintRange:
      return negatedFilter<NegatedBigintRange>(filter, value, refined);

    case FilterKind::kNegatedBigintValuesUsingHashTable:
      return negatedFilter<NegatedBigintValuesUsingHashTable>(
          filter, value, refined);

    case FilterKind::kNegatedBigintValuesUsingBitmask:
      return negatedFilter<NegatedBigintValuesUsingBitmask>(
          filter, value, refined);

    case FilterKind::kNegatedBytesRange:
      return negatedFilter<NegatedBytesRange>(filter, value, refined);

    case FilterKind::kNegatedBytesValues:
      return negatedFilter<NegatedBytesValues>(filter, value, refined);

    default:
      // Multi-ranges, bloom filters, hugeint ranges and values, timestamp
      // ranges and bool values are not modeled; use a neutral default.
      return Selectivity::unknown(nullFraction);
  }
}

} // namespace facebook::axiom::optimizer

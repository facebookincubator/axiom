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

#include "axiom/optimizer/ExprEstimator.h"

#include <algorithm>

#include <folly/container/F14Set.h>

#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/UnionConstraints.h"

namespace facebook::axiom::optimizer {

namespace {

// Returns the exact statistics of 'values', all of type 'type', except their
// children: their distinct count, bounds, and null and true fractions.
Value literalSummary(
    TypeCP type,
    const std::vector<const velox::Variant*>& values) {
  Value result(type);
  std::vector<const velox::Variant*> nonNull;
  for (const auto* value : values) {
    if (!value->isNull()) {
      nonNull.push_back(value);
    }
  }
  if (!values.empty()) {
    result.nullFraction =
        static_cast<float>(values.size() - nonNull.size()) / values.size();
  }
  result.nullable = nonNull.size() < values.size();
  if (nonNull.empty()) {
    result.cardinality = 0;
    return result;
  }

  folly::F14FastSet<
      const velox::Variant*,
      decltype([](const velox::Variant* value) { return value->hash(); }),
      decltype([](const velox::Variant* left, const velox::Variant* right) {
        return *left == *right;
      })>
      distinct(nonNull.begin(), nonNull.end());
  result.cardinality = distinct.size();

  if (type->isPrimitiveType()) {
    const auto less = [](const velox::Variant* left,
                         const velox::Variant* right) {
      return *left < *right;
    };
    result.min = *std::ranges::min_element(nonNull, less);
    result.max = *std::ranges::max_element(nonNull, less);
  }
  if (type->kind() == velox::TypeKind::BOOLEAN) {
    result.trueFraction =
        static_cast<float>(std::ranges::count_if(
            nonNull,
            [](const velox::Variant* value) { return value->value<bool>(); })) /
        nonNull.size();
  }

  return result;
}

// Returns the exact statistics of the children of 'values', all of type
// 'type': an array's elements, a map's keys and values, a row's fields. Returns
// nullptr for a type without children.
const Value* const* literalChildren(
    TypeCP type,
    const std::vector<const velox::Variant*>& values) {
  if (!type->isArray() && !type->isMap() && !type->isRow()) {
    return nullptr;
  }
  std::vector<std::vector<const velox::Variant*>> childValues(type->size());
  for (const auto* value : values) {
    if (value->isNull()) {
      continue;
    }
    if (type->isArray()) {
      for (const auto& element : value->array()) {
        childValues[0].push_back(&element);
      }
    } else if (type->isMap()) {
      for (const auto& [key, mapValue] : value->map()) {
        childValues[0].push_back(&key);
        childValues[1].push_back(&mapValue);
      }
    } else {
      for (size_t i = 0; i < type->size(); ++i) {
        childValues[i].push_back(&value->row()[i]);
      }
    }
  }
  std::vector<Value> children;
  children.reserve(type->size());
  for (size_t i = 0; i < type->size(); ++i) {
    const TypeCP childType = type->childAt(i).get();
    children.push_back(literalSummary(childType, childValues[i]));
    children.back().children = literalChildren(childType, childValues[i]);
  }
  return Value::makeChildren(type, children);
}

// Returns the statistics of 'subfield' of 'value' (see
// FunctionMetadata::DrawnFrom). nullptr when unknown.
const Value* valueAt(const Value& value, uint32_t subfield) {
  return subfield == 0 ? &value : value.child(subfield - 1);
}

// Returns the type of 'subfield' of a value of 'type'.
TypeCP typeAt(TypeCP type, uint32_t subfield) {
  return subfield == 0 ? type : type->childAt(subfield - 1).get();
}

// Returns 'value' with the statistics of 'subfield' replaced by 'source''s
// NDV, min, max, size and children. The null and true fractions and the other
// children are kept.
Value narrowAt(const Value& value, uint32_t subfield, const Value& source) {
  if (subfield == 0) {
    Value result = value;
    if (source.cardinality.has_value()) {
      result.cardinality = source.cardinality;
    }
    result.min = source.min;
    result.max = source.max;
    result.avgSizeInBytes = source.avgSizeInBytes;
    result.children = source.children;
    return result;
  }
  const uint32_t index = subfield - 1;
  const Value* known = value.child(index);
  const Value narrowed = narrowAt(
      known != nullptr ? *known : Value(value.type->childAt(index).get()),
      0,
      source);
  std::vector<const Value*> children(value.type->size());
  for (uint32_t i = 0; i < children.size(); ++i) {
    children[i] = i == index ? &narrowed : value.child(i);
  }
  Value result = value;
  result.children = Value::makeChildren(value.type, children);
  return result;
}

// Returns 'estimate', the estimate of argument 'index' of 'call'. A literal's
// children are derived here, when a rule reads them.
Value argument(const Call& call, uint32_t index, Value estimate) {
  Value result = std::move(estimate);
  const ExprCP arg = call.argAt(index);
  if (result.children == nullptr && arg->is(PlanType::kLiteralExpr)) {
    result.children =
        literalChildren(result.type, {&arg->as<Literal>()->literal()});
  }
  return result;
}

// Returns where the result values of special form 'form' with 'numArgs'
// arguments come from (see FunctionMetadata::DrawnFrom).
std::vector<FunctionMetadata::DrawnFrom> specialFormDrawnFrom(
    logical_plan::SpecialForm form,
    size_t numArgs) {
  using DrawnFrom = FunctionMetadata::DrawnFrom;
  using logical_plan::SpecialForm;
  // The arguments at 'first', 'first' + 2, ..., and the last one, an ELSE,
  // when it is not at such a position.
  const auto thenArguments = [&](uint32_t first) {
    std::vector<DrawnFrom> drawnFrom;
    for (uint32_t i = first; i < numArgs; i += 2) {
      drawnFrom.push_back(DrawnFrom::resultValue().drawnFromValue(i));
    }
    if (numArgs > first && (numArgs - first) % 2 == 0) {
      drawnFrom.push_back(DrawnFrom::resultValue().drawnFromValue(numArgs - 1));
    }
    return drawnFrom;
  };
  switch (form) {
    case SpecialForm::kCoalesce:
      return DrawnFrom::resultValue().fromEachArgument(numArgs);
    case SpecialForm::kTry:
    case SpecialForm::kNullIf:
      return {DrawnFrom::resultValue().drawnFromValue(0)};
    // if(condition, then, [else]).
    case SpecialForm::kIf: {
      std::vector<DrawnFrom> drawnFrom;
      for (uint32_t i = 1; i < numArgs; ++i) {
        drawnFrom.push_back(DrawnFrom::resultValue().drawnFromValue(i));
      }
      return drawnFrom;
    }
    // switch(when1, then1, ..., [else]).
    case SpecialForm::kSwitch:
      return thenArguments(1);
    // case(subject, value1, then1, ..., [else]).
    case SpecialForm::kCase:
      return thenArguments(2);
    default:
      return {};
  }
}

// Returns where 'call's result values come from (see
// FunctionMetadata::DrawnFrom).
std::vector<FunctionMetadata::DrawnFrom> drawnFrom(const Call& call) {
  if (const auto form = SpecialFormCallNames::tryFromCallName(call.name())) {
    return specialFormDrawnFrom(*form, call.args().size());
  }
  std::vector<TypeCP> argTypes;
  argTypes.reserve(call.args().size());
  for (const auto* arg : call.args()) {
    argTypes.push_back(arg->value().type);
  }
  const auto* metadata = call.metadata();
  if (metadata == nullptr || !metadata->drawnFrom) {
    return {};
  }
  return metadata->drawnFrom(argTypes);
}

// The values a result subfield is drawn from, or nullopt when one of them is
// unknown.
struct DrawnValues {
  uint32_t subfield;
  std::optional<std::vector<Value>> values;
};

// Returns the values each subfield of 'call's result is drawn from, in the
// order 'drawnFrom' lists the subfields. 'argumentEstimate(i)' returns the
// estimate of argument i.
std::vector<DrawnValues>
drawnValues(const Call& call, TypeCP resultType, const auto& argumentEstimate) {
  std::vector<DrawnValues> result;
  // The arguments each entry of 'result' draws whole.
  std::vector<PlanObjectSet> wholeArgs;
  for (const auto& drawn : drawnFrom(call)) {
    VELOX_CHECK_LT(drawn.arg, call.args().size(), "{}", call.name());
    VELOX_CHECK(
        typeAt(resultType, drawn.resultSubfield)
            ->equivalent(*typeAt(
                call.argAt(drawn.arg)->value().type, drawn.argSubfield)),
        "Drawn-from subfields must have the same type: {}",
        call.name());
    auto it =
        std::ranges::find(result, drawn.resultSubfield, &DrawnValues::subfield);
    if (it == result.end()) {
      it = result.insert(
          result.end(), {drawn.resultSubfield, std::vector<Value>{}});
      wholeArgs.emplace_back();
    }
    // An argument drawn whole more than once adds no values.
    if (drawn.argSubfield == 0) {
      PlanObjectSet& seen = wholeArgs[it - result.begin()];
      if (seen.contains(call.argAt(drawn.arg))) {
        continue;
      }
      seen.add(call.argAt(drawn.arg));
    }
    const Value source = argument(call, drawn.arg, argumentEstimate(drawn.arg));
    const Value* value = valueAt(source, drawn.argSubfield);
    if (value == nullptr) {
      it->values.reset();
    } else if (it->values.has_value()) {
      it->values->push_back(*value);
    }
  }
  return result;
}

// Returns 'result' with 'subfield' narrowed to the union of 'values': the
// NDV and range of a union's column. The other statistics are kept.
Value narrowToUnion(
    const Value& result,
    uint32_t subfield,
    std::span<const Value> values) {
  std::vector<const Value*> inputs;
  inputs.reserve(values.size());
  for (const Value& value : values) {
    inputs.push_back(&value);
  }
  // Each input counts once: only the NDV and range are kept, which do not
  // depend on row counts.
  const std::vector<std::optional<float>> weights(values.size(), 1.0f);
  const Value combined = UnionConstraints::combine(inputs, weights);
  const Value* current = valueAt(result, subfield);
  Value narrowed =
      current != nullptr ? *current : Value(typeAt(result.type, subfield));
  narrowed.cardinality = combined.cardinality;
  narrowed.min = combined.min;
  narrowed.max = combined.max;
  return narrowAt(result, subfield, narrowed);
}

// Returns 'result' narrowed at each subfield whose values 'call' draws from an
// argument. A subfield drawn from several arguments takes the NDV and range of
// their union. 'argumentEstimate(i)' returns the estimate of argument i.
Value narrowDrawnFrom(
    const Call& call,
    Value result,
    const auto& argumentEstimate) {
  for (const auto& [subfield, values] :
       drawnValues(call, result.type, argumentEstimate)) {
    if (!values.has_value()) {
      continue;
    }
    result = values->size() == 1 ? narrowAt(result, subfield, values->front())
                                 : narrowToUnion(result, subfield, *values);
  }
  return result;
}

// Returns 'result', the estimate of 'call', with the nullability and the null
// and true fractions of a conditional: `__if`, `__switch`, `__case` or
// `__coalesce`. A conditional other than `__coalesce` is null where the result
// it returns is null, or where no WHEN matches and it has no ELSE. How often it
// returns each result is unknown, so it keeps a fraction they all share (see
// UnionConstraints::combine). `__coalesce` is null only where every argument
// is: its null fraction is 0 if an argument's is, and otherwise the product of
// theirs, assuming distinct arguments are independent.
Value withConditionalNulls(
    const Call& call,
    const std::vector<Value>& args,
    Value result) {
  using logical_plan::SpecialForm;
  const auto form = SpecialFormCallNames::tryFromCallName(call.name());
  if (!form.has_value() ||
      (*form != SpecialForm::kIf && *form != SpecialForm::kSwitch &&
       *form != SpecialForm::kCase && *form != SpecialForm::kCoalesce)) {
    return result;
  }

  // The estimate of each distinct argument the result is drawn from.
  std::vector<const Value*> results;
  PlanObjectSet seen;
  for (const auto& drawn : specialFormDrawnFrom(*form, args.size())) {
    if (!seen.contains(call.argAt(drawn.arg))) {
      seen.add(call.argAt(drawn.arg));
      results.push_back(&args[drawn.arg]);
    }
  }

  if (*form == SpecialForm::kCoalesce) {
    result.nullable = std::ranges::all_of(
        results, [](const Value* value) { return value->nullable; });
    result.nullFraction = 1.0f;
    for (const Value* value : results) {
      if (value->nullFraction == 0.0f) {
        result.nullFraction = 0.0f;
        break;
      }
      result.nullFraction = mul(result.nullFraction, value->nullFraction);
    }
    return result;
  }

  // WHEN and THEN pairs, after the subject of CASE, then an optional ELSE.
  const size_t firstWhen{*form == SpecialForm::kCase ? 1UL : 0UL};
  std::optional<Value> nullValue;
  if ((args.size() - firstWhen) % 2 == 0) {
    const velox::Variant null = velox::Variant::null(result.type->kind());
    nullValue = literalSummary(result.type, {&null});
    results.push_back(&*nullValue);
  }
  const std::vector<std::optional<float>> unknownCounts(results.size());
  const Value combined = UnionConstraints::combine(results, unknownCounts);
  result.nullable = combined.nullable;
  result.nullFraction = combined.nullFraction;
  result.trueFraction = combined.trueFraction;
  return result;
}

} // namespace

Value ExprEstimator::estimate(ExprCP expr, bool update) {
  const bool isLeaf =
      expr->is(PlanType::kLiteralExpr) || expr->is(PlanType::kColumnExpr);
  if (!update || isLeaf) {
    if (const auto it = constraints_.find(expr); it != constraints_.end()) {
      return it->second;
    }
  }

  Value result = expr->value();
  if (expr->is(PlanType::kLiteralExpr)) {
    // A literal's children are derived when a rule reads them (see
    // 'argument').
    result = literalSummary(result.type, {&expr->as<Literal>()->literal()});
  } else if (expr->is(PlanType::kFieldExpr)) {
    const auto* field = expr->as<Field>();
    const Value base = estimate(field->base(), update);
    result = base.field(
        field->field() != nullptr
            ? base.type->asRow().getChildIdx(field->field())
            : field->index());
  } else if (expr->is(PlanType::kCallExpr)) {
    result = estimateCall(*expr->as<Call>(), update);
  }

  result = clampCardinality(result);
  constraints_.insert_or_assign(expr, result);
  return result;
}

Value ExprEstimator::estimateCall(const Call& call, bool update) {
  VELOX_CHECK(
      !call.containsFunction(FunctionSet::kAggregate),
      "Expression cannot contain an aggregate function call: {}",
      call.toString());
  std::vector<Value> args;
  args.reserve(call.args().size());
  for (const auto* arg : call.args()) {
    args.push_back(estimate(arg, update));
  }

  // A row field's statistics are the row's child (see Value::field). The
  // index is an INTEGER literal.
  if (call.name() == SpecialFormCallNames::kDereference) {
    return args[0].field(
        static_cast<uint32_t>(integerValue(&call.literalAt(1))));
  }

  // The largest NDV among the inputs; unknown if any input's is unknown. A
  // lambda's inputs are the columns it reads from outside.
  Value result = call.value();
  std::optional<float> maxCardinality = 1.0f;
  for (size_t i = 0; i < args.size(); ++i) {
    if (call.argAt(i)->is(PlanType::kLambdaExpr)) {
      call.argAt(i)->columns().forEach<Column>([&](ColumnCP column) {
        maxCardinality =
            maxOf(maxCardinality, estimate(column, update).cardinality);
      });
    } else {
      maxCardinality = maxOf(maxCardinality, args[i].cardinality);
    }
  }
  result.cardinality = maxCardinality;

  // Field i of a constructed row takes argument i's statistics.
  if (call.isRowConstructor()) {
    result.children = Value::makeChildren(result.type, args);
    return result;
  }

  return withConditionalNulls(
      call, args, narrowDrawnFrom(call, std::move(result), [&](uint32_t i) {
        return args[i];
      }));
}

Value ExprEstimator::estimateAggregate(
    const Aggregate& aggregate,
    std::optional<float> numGroups) {
  return narrowDrawnFrom(
      aggregate, Value(aggregate.value().type, numGroups), [&](uint32_t i) {
        return estimate(aggregate.argAt(i));
      });
}

} // namespace facebook::axiom::optimizer

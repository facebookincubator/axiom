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

#include "axiom/optimizer/ExprFactory.h"

#include <algorithm>

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>

#include "axiom/optimizer/FunctionRegistry.h"
#include "velox/exec/AggregateFunctionRegistry.h"

namespace facebook::axiom::optimizer {

ExprCP ExprFactory::makeCall(
    Name name,
    Value value,
    ExprVector arguments,
    bool specialForm) const {
  const FunctionSet functions =
      Call::unionArgFunctions(functionBits(name, specialForm), arguments);
  return builder_.makeCall(name, value, std::move(arguments), functions);
}

ExprCP ExprFactory::makeBooleanCall(
    Name name,
    ExprVector arguments,
    bool specialForm) const {
  return makeCall(
      name,
      Value(toType(velox::BOOLEAN()), 2),
      std::move(arguments),
      specialForm);
}

ExprCP ExprFactory::makeAnd(ExprCP lhs, ExprCP rhs) const {
  if (lhs == rhs && !lhs->containsNonDeterministic()) {
    return lhs;
  }
  return makeBooleanCall(
      SpecialFormCallNames::kAnd, {lhs, rhs}, /*specialForm=*/true);
}

namespace {

// Recursively appends conjuncts/disjuncts of `expr` to `out` by
// descending through calls named `targetName`.
void flattenInto(ExprCP expr, Name targetName, ExprVector& out) {
  if (expr->is(PlanType::kCallExpr) && expr->as<Call>()->name() == targetName) {
    for (ExprCP arg : expr->as<Call>()->args()) {
      flattenInto(arg, targetName, out);
    }
    return;
  }
  out.push_back(expr);
}

} // namespace

ExprVector ExprFactory::flattenAnd(ExprCP expr) {
  ExprVector conjuncts;
  flattenInto(expr, SpecialFormCallNames::kAnd, conjuncts);
  return conjuncts;
}

void ExprFactory::flattenAnd(ExprCP expr, ExprVector& conjuncts) {
  flattenInto(expr, SpecialFormCallNames::kAnd, conjuncts);
}

ExprCP ExprFactory::makeOr(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      SpecialFormCallNames::kOr, {lhs, rhs}, /*specialForm=*/true);
}

ExprVector ExprFactory::flattenOr(ExprCP expr) {
  ExprVector disjuncts;
  flattenInto(expr, SpecialFormCallNames::kOr, disjuncts);
  return disjuncts;
}

void ExprFactory::flattenOr(ExprCP expr, ExprVector& disjuncts) {
  flattenInto(expr, SpecialFormCallNames::kOr, disjuncts);
}

ExprCP ExprFactory::makeNot(ExprCP arg) const {
  const Name name = builder_.functionNames().negation;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeNot requires not registered via "
      "FunctionRegistry::registerNegation; the active dialect did not "
      "register it");
  return makeBooleanCall(name, {arg}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeEq(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      builder_.functionNames().equality, {lhs, rhs}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeNotDistinctFrom(ExprCP lhs, ExprCP rhs) const {
  const Name name = builder_.functionNames().distinctFrom;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeNotDistinctFrom requires distinct-from registered via "
      "FunctionRegistry::registerDistinctFrom; the active dialect did not "
      "register it");
  return makeNot(makeBooleanCall(name, {lhs, rhs}, /*specialForm=*/false));
}

std::optional<std::pair<ExprCP, ExprCP>> ExprFactory::equality(ExprCP expr) {
  if (expr->isNot(PlanType::kCallExpr)) {
    return std::nullopt;
  }
  const auto* call = expr->as<Call>();
  if (call->name() != queryCtx()->functionNames().equality) {
    return std::nullopt;
  }
  return std::pair{call->args()[0], call->args()[1]};
}

std::optional<std::pair<ExprCP, ExprCP>> ExprFactory::notDistinctFrom(
    ExprCP expr) {
  const auto& names = queryCtx()->functionNames();
  if (!isCallExpr(expr, names.negation)) {
    return std::nullopt;
  }
  ExprCP negated = expr->as<Call>()->args()[0];
  if (!isCallExpr(negated, names.distinctFrom)) {
    return std::nullopt;
  }
  const auto* call = negated->as<Call>();
  return std::pair{call->args()[0], call->args()[1]};
}

std::optional<std::pair<ExprCP, ExprCP>> ExprFactory::literalEquality(
    ExprCP expr) {
  const auto sides = equality(expr);
  if (!sides.has_value() || !sides->second->isLiteral()) {
    return std::nullopt;
  }
  return sides;
}

ExprCP ExprFactory::makeLessThan(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      builder_.functionNames().lt, {lhs, rhs}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeBigintAdd(ExprCP lhs, ExprCP rhs) const {
  VELOX_CHECK_EQ(lhs->value().type->kind(), velox::TypeKind::BIGINT);
  VELOX_CHECK_EQ(rhs->value().type->kind(), velox::TypeKind::BIGINT);
  return makeCall(
      builder_.internalFunctionNames().bigintAdd,
      Value(lhs->value().type),
      {lhs, rhs},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeArrayAppend(ExprCP array, ExprCP element) const {
  return makeCall(
      builder_.internalFunctionNames().arrayAppend,
      Value(array->value().type),
      {array, element},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeArrayPrepend(ExprCP element, ExprCP array) const {
  return makeCall(
      builder_.internalFunctionNames().arrayPrepend,
      Value(array->value().type),
      {element, array},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeArrayContains(ExprCP array, ExprCP element) const {
  return makeBooleanCall(
      builder_.internalFunctionNames().arrayContains,
      {array, element},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeArraysOverlap(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      builder_.internalFunctionNames().arraysOverlap,
      {lhs, rhs},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeIn(ExprCP value, std::vector<velox::Variant> values)
    const {
  VELOX_CHECK(!values.empty());
  folly::F14FastSet<velox::Variant, velox::Variant::Hasher> seen;
  seen.reserve(values.size());
  std::erase_if(values, [&](const auto& element) {
    return !seen.insert(element).second;
  });

  const TypeCP type = value->value().type;
  if (values.size() > 1) {
    ExprCP list = makeLiteral(
        velox::Variant::array(std::move(values)),
        toType(velox::ARRAY(toTypePtr(type))));
    return makeBooleanCall(
        SpecialFormCallNames::kIn, {value, list}, /*specialForm=*/true);
  }

  return makeEq(value, makeLiteral(std::move(values.front()), type));
}

ExprCP ExprFactory::makeLiteral(velox::Variant value, TypeCP type) const {
  return builder_.makeLiteral(std::move(value), type);
}

ExprCP ExprFactory::makeNull(TypeCP type) const {
  return makeLiteral(velox::Variant::null(type->kind()), type);
}

ExprCP ExprFactory::makeLessThanOrEqual(ExprCP lhs, ExprCP rhs) const {
  const Name name = builder_.functionNames().lte;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeLessThanOrEqual requires lessThanOrEqual registered "
      "via FunctionRegistry::registerLessThanOrEqual; the active dialect did "
      "not register it");
  return makeBooleanCall(name, {lhs, rhs}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeGreaterThan(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      builder_.functionNames().gt, {lhs, rhs}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeGreaterThanOrEqual(ExprCP lhs, ExprCP rhs) const {
  return makeBooleanCall(
      builder_.functionNames().gte, {lhs, rhs}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeBetween(ExprCP value, ExprCP lower, ExprCP upper)
    const {
  return makeBooleanCall(
      builder_.functionNames().between,
      {value, lower, upper},
      /*specialForm=*/false);
}

ExprCP ExprFactory::makeCardinality(ExprCP value) const {
  const Name name = builder_.functionNames().cardinality;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeCardinality requires cardinality registered via "
      "FunctionRegistry::registerCardinality; the active dialect did not "
      "register it");
  return makeCall(
      name, Value(toType(velox::BIGINT())), {value}, /*specialForm=*/false);
}

namespace {

// Builds a call of ranking window function 'name', which the dialect
// registers through 'registration'.
ExprCP makeRanking(
    Builder& builder,
    Name name,
    std::string_view function,
    std::string_view registration) {
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "The active dialect must register a ranking window function through "
      "FunctionRegistry: {}, {}",
      function,
      registration);
  // Window functions are non-deterministic with non-default null behavior.
  return builder.makeCall(
      name,
      Value(toType(velox::BIGINT())),
      {},
      FunctionSet{} | FunctionSet::kNonDeterministic |
          FunctionSet::kNonDefaultNullBehavior);
}

} // namespace

ExprCP ExprFactory::makeRowNumber() const {
  return makeRanking(
      builder_,
      builder_.functionNames().rowNumber,
      "row_number",
      "registerRowNumber");
}

ExprCP ExprFactory::makeRank() const {
  return makeRanking(
      builder_, builder_.functionNames().rank, "rank", "registerRank");
}

ExprCP ExprFactory::makeDenseRank() const {
  return makeRanking(
      builder_,
      builder_.functionNames().denseRank,
      "dense_rank",
      "registerDenseRank");
}

AggregateCP ExprFactory::makeCountStar(const Value& value) const {
  const Name name = builder_.functionNames().count;
  VELOX_USER_CHECK_NOT_NULL(
      name, "The active dialect must register a count aggregate function");
  return builder_.makeAggregate(
      name,
      value,
      /*args=*/{},
      FunctionSet{},
      /*isDistinct=*/false,
      /*condition=*/nullptr,
      /*intermediateType=*/toType(velox::BIGINT()),
      /*orderKeys=*/{},
      /*orderTypes=*/{});
}

ExprCP ExprFactory::makeRowConstructor(ExprVector arguments, TypeCP rowType)
    const {
  return makeCall(
      SpecialFormCallNames::kRowConstructor,
      Value(rowType),
      std::move(arguments),
      /*specialForm=*/true);
}

ExprCP ExprFactory::makeComposite(const ExprVector& fields) const {
  VELOX_CHECK(!fields.empty());
  if (fields.size() == 1) {
    return fields.front();
  }
  return makeRowConstructor(fields, compositeType(fields));
}

TypeCP ExprFactory::compositeType(const ExprVector& fields) {
  VELOX_CHECK(!fields.empty());
  if (fields.size() == 1) {
    return fields.front()->value().type;
  }
  std::vector<velox::TypePtr> types;
  types.reserve(fields.size());
  for (ExprCP field : fields) {
    types.push_back(toTypePtr(field->value().type));
  }
  return toType(velox::ROW(std::move(types)));
}

ExprCP ExprFactory::makeSamplePredicate(double fraction) const {
  const Name randName = builder_.functionNames().random;
  VELOX_USER_CHECK_NOT_NULL(
      randName,
      "BERNOULLI sampling requires a 'rand' function registered via "
      "FunctionRegistry::registerRandom; the active dialect did not register "
      "it");
  const Name ltName = builder_.functionNames().lt;
  VELOX_USER_CHECK_NOT_NULL(
      ltName,
      "BERNOULLI sampling requires lessThan registered via "
      "FunctionRegistry::registerLessThan; the active dialect did not register "
      "it");

  ExprCP randCall = builder_.makeCall(
      randName,
      Value(toType(velox::DOUBLE())),
      /*args=*/{},
      functionBits(randName, /*specialForm=*/false));
  ExprCP threshold =
      builder_.makeLiteral(velox::Variant(fraction), toType(velox::DOUBLE()));
  return makeBooleanCall(ltName, {randCall, threshold}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeIsNull(ExprCP arg) const {
  const Name name = builder_.functionNames().isNull;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeIsNull requires is_null registered via "
      "FunctionRegistry::registerIsNull; the active dialect did not "
      "register it");
  return makeBooleanCall(name, {arg}, /*specialForm=*/false);
}

ExprCP ExprFactory::makeCoalesce(ExprCP value, ExprCP fallback) const {
  return makeCall(
      SpecialFormCallNames::kCoalesce,
      value->value(),
      {value, fallback},
      /*specialForm=*/true);
}

ExprCP ExprFactory::makeFail(ExprCP message, TypeCP type) const {
  const Name name = builder_.functionNames().fail;
  VELOX_USER_CHECK_NOT_NULL(
      name,
      "ExprFactory::makeFail requires fail registered via "
      "FunctionRegistry::registerFail; the active dialect did not register it");
  ExprCP fail = makeCall(
      name,
      Value(toType(velox::UNKNOWN()), 1),
      {message},
      /*specialForm=*/false);
  return makeCall(
      SpecialFormCallNames::kCast,
      Value(type, 1),
      {fail},
      /*specialForm=*/true);
}

ExprCP ExprFactory::makeIf(ExprCP condition, ExprCP thenExpr, ExprCP elseExpr)
    const {
  return makeCall(
      SpecialFormCallNames::kIf,
      thenExpr->value(),
      {condition, thenExpr, elseExpr},
      /*specialForm=*/true);
}

ExprCP ExprFactory::makeSwitch(
    const std::vector<std::pair<ExprCP, ExprCP>>& when,
    ExprCP elseExpr) const {
  VELOX_CHECK(!when.empty(), "makeSwitch requires at least one condition");

  ExprVector arguments;
  arguments.reserve(when.size() * 2 + 1);
  for (const auto& [condition, result] : when) {
    arguments.push_back(condition);
    arguments.push_back(result);
  }
  arguments.push_back(elseExpr);

  return makeCall(
      SpecialFormCallNames::kSwitch,
      when.front().second->value(),
      std::move(arguments),
      /*specialForm=*/true);
}

namespace {

// Maps each call, field and lambda reached under one mapping to its rewrite.
using ReplaceMemo = folly::F14FastMap<ExprCP, ExprCP>;

// Rewrites `expr` under `mapping`. `memo` holds the rewrites already made under
// the same mapping and records the new ones.
ExprCP replaceExpr(
    const ExprFactory& factory,
    ExprCP expr,
    const ExprFactory::ExprSubstitution& mapping,
    ReplaceMemo& memo);

// Rebuilds `call` with each argument replaced, sharing the original
// when no argument changed.
ExprCP replaceInCall(
    const ExprFactory& factory,
    const Call* call,
    const ExprFactory::ExprSubstitution& mapping,
    ReplaceMemo& memo) {
  ExprVector newArgs;
  newArgs.reserve(call->args().size());

  bool anyChange = false;
  for (ExprCP arg : call->args()) {
    ExprCP newArg = replaceExpr(factory, arg, mapping, memo);
    anyChange |= newArg != arg;
    newArgs.push_back(newArg);
  }

  if (!anyChange) {
    return call;
  }

  return factory.rebuildCall(call, std::move(newArgs));
}

// Rebuilds `field` with its base replaced, sharing the original when the
// base did not change.
ExprCP replaceInField(
    const ExprFactory& factory,
    const Field* field,
    const ExprFactory::ExprSubstitution& mapping,
    ReplaceMemo& memo) {
  ExprCP newBase = replaceExpr(factory, field->base(), mapping, memo);
  if (newBase == field->base()) {
    return field;
  }
  return factory.rebuildField(field, newBase);
}

// Rebuilds `lambda` with its body replaced. The lambda's bound args shadow
// anything outside, so they are dropped from the mapping before recursing.
ExprCP replaceInLambda(
    const ExprFactory& factory,
    const Lambda* lambda,
    const ExprFactory::ExprSubstitution& mapping,
    ReplaceMemo& memo) {
  const bool shadowsMapping = std::ranges::any_of(
      lambda->args(),
      [&](ColumnCP boundArg) { return mapping.contains(boundArg); });
  ExprCP newBody{nullptr};
  if (!shadowsMapping) {
    // The body can capture subexpressions that the enclosing expression also
    // reads, so it shares the memo.
    newBody = replaceExpr(factory, lambda->body(), mapping, memo);
  } else {
    // The body sees a narrower mapping, so it gets a memo of its own.
    ExprFactory::ExprSubstitution visible{mapping};
    for (ColumnCP boundArg : lambda->args()) {
      visible.erase(boundArg);
    }
    ReplaceMemo bodyMemo;
    newBody = replaceExpr(factory, lambda->body(), visible, bodyMemo);
  }
  if (newBody == lambda->body()) {
    return lambda;
  }
  return factory.rebuildLambda(lambda, newBody);
}

ExprFactory::ExprSubstitution toSubstitution(
    const ColumnVector& sources,
    const ExprVector& targets) {
  VELOX_CHECK_EQ(sources.size(), targets.size());
  ExprFactory::ExprSubstitution mapping;
  mapping.reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    const auto [it, inserted] = mapping.emplace(sources[i], targets[i]);
    VELOX_CHECK(
        inserted || it->second == targets[i],
        "Conflicting substitution targets for source: {}",
        sources[i]->toString());
  }
  return mapping;
}

ExprCP replaceExpr(
    const ExprFactory& factory,
    ExprCP expr,
    const ExprFactory::ExprSubstitution& mapping,
    ReplaceMemo& memo) {
  if (expr == nullptr) {
    return nullptr;
  }
  if (auto it = mapping.find(expr); it != mapping.end()) {
    return it->second;
  }
  if (auto it = memo.find(expr); it != memo.end()) {
    return it->second;
  }
  ExprCP result{nullptr};
  switch (expr->type()) {
    case PlanType::kColumnExpr:
    case PlanType::kLiteralExpr:
      return expr;
    case PlanType::kCallExpr:
      result = replaceInCall(factory, expr->as<Call>(), mapping, memo);
      break;
    case PlanType::kFieldExpr:
      result = replaceInField(factory, expr->as<Field>(), mapping, memo);
      break;
    case PlanType::kLambdaExpr:
      result = replaceInLambda(factory, expr->as<Lambda>(), mapping, memo);
      break;
    default:
      VELOX_NYI(
          "ExprFactory::replace: unsupported expression type {}",
          expr->typeName());
  }
  memo.emplace(expr, result);
  return result;
}

} // namespace

ExprCP ExprFactory::replace(ExprCP expr, const ExprSubstitution& mapping)
    const {
  ReplaceMemo memo;
  return replaceExpr(*this, expr, mapping, memo);
}

ExprVector ExprFactory::replace(
    const ExprVector& exprs,
    const ExprSubstitution& mapping) const {
  ReplaceMemo memo;
  ExprVector result;
  result.reserve(exprs.size());
  for (ExprCP expr : exprs) {
    result.push_back(replaceExpr(*this, expr, mapping, memo));
  }
  return result;
}

ExprCP ExprFactory::substitute(
    ExprCP expr,
    const ColumnVector& sources,
    const ExprVector& targets) const {
  return replace(expr, toSubstitution(sources, targets));
}

ExprVector ExprFactory::substitute(
    const ExprVector& exprs,
    const ColumnVector& sources,
    const ExprVector& targets) const {
  return replace(exprs, toSubstitution(sources, targets));
}

ExprCP ExprFactory::rebuildField(const Field* field, ExprCP base) const {
  if (field->field() != nullptr) {
    return make<Field>(field->value().type, base, field->field());
  }
  return make<Field>(field->value().type, base, field->index());
}

ExprCP ExprFactory::rebuildLambda(const Lambda* lambda, ExprCP body) const {
  return make<Lambda>(lambda->args(), lambda->value().type, body);
}

ExprCP ExprFactory::rebuildCall(const Call* call, ExprVector args) const {
  const FunctionSet functions =
      Call::unionArgFunctions(call->functions(), args);
  return builder_.makeCall(
      call->name(), call->value(), std::move(args), functions);
}

AggregateCP ExprFactory::rebuildAggregate(
    AggregateCP aggregate,
    ExprVector args) const {
  std::vector<velox::TypePtr> argTypes;
  argTypes.reserve(args.size());
  for (ExprCP arg : args) {
    argTypes.push_back(toTypePtr(arg->value().type));
  }
  return builder_.makeAggregate(
      aggregate->name(),
      Value(
          toType(velox::exec::resolveResultType(aggregate->name(), argTypes))),
      std::move(args),
      aggregate->ownFunctions(),
      aggregate->isDistinct(),
      aggregate->condition(),
      toType(velox::exec::resolveIntermediateType(aggregate->name(), argTypes)),
      aggregate->orderKeys(),
      aggregate->orderTypes(),
      aggregate->specialKind(),
      aggregate->allowFallback());
}

} // namespace facebook::axiom::optimizer

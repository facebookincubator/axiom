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

#include "axiom/optimizer/ExprSimplifier.h"

#include "axiom/optimizer/PlanUtils.h"

#include <algorithm>
#include "axiom/optimizer/Domain.h"
#include "axiom/optimizer/ExprEmitter.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/ExprRewriter.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/QueryGraph.h"
#include "velox/core/Expressions.h"
#include "velox/expression/ConstantExpr.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SelectivityVector.h"

namespace facebook::axiom::optimizer {

namespace {

// Returns the value of 'expr', which must be a Literal.
const velox::Variant& literalValue(ExprCP expr) {
  return expr->as<Literal>()->literal();
}

// Returns the values of IN arguments '[value, list...]' when the list holds one
// literal of the value's type per value, the form ExprFactory::makeIn folds.
// Returns std::nullopt otherwise, including for makeIn's own form, whose list
// is one ARRAY literal.
std::optional<std::vector<velox::Variant>> literalInValues(
    const ExprVector& args) {
  if (args.size() < 2) {
    return std::nullopt;
  }
  std::vector<velox::Variant> values;
  values.reserve(args.size() - 1);
  for (size_t i = 1; i < args.size(); ++i) {
    if (!args[i]->isLiteral() ||
        !args[i]->value().type->equivalent(*args[0]->value().type)) {
      return std::nullopt;
    }
    values.push_back(literalValue(args[i]));
  }
  return values;
}

// If `orExpr` is an OR call and its disjuncts share AND-conjuncts,
// appends those common conjuncts to `common` and sets `*residual` to
// the rewritten OR (or nullptr when a disjunct was fully subsumed and
// the OR is trivially true once `common` holds). Returns true iff
// any factoring was performed; on false, `common` and `*residual`
// are unmodified.
bool tryFactorOr(
    Builder& builder,
    ExprCP orExpr,
    ExprVector& common,
    ExprCP* residual) {
  if (!orExpr->isCall(SpecialFormCallNames::kOr)) {
    return false;
  }
  ExprVector disjuncts = ExprFactory::flattenOr(orExpr);

  // Dedup disjuncts. Hash-cons guarantees pointer equality for
  // structurally identical exprs.
  folly::F14FastSet<ExprCP> seen;
  ExprVector uniqueDisjuncts;
  uniqueDisjuncts.reserve(disjuncts.size());
  for (ExprCP disjunct : disjuncts) {
    if (seen.insert(disjunct).second) {
      uniqueDisjuncts.push_back(disjunct);
    }
  }
  if (uniqueDisjuncts.size() < 2) {
    return false;
  }

  // Flatten each disjunct into its AND-conjuncts.
  std::vector<ExprVector> perDisjunctConjuncts;
  perDisjunctConjuncts.reserve(uniqueDisjuncts.size());
  for (ExprCP disjunct : uniqueDisjuncts) {
    perDisjunctConjuncts.push_back(ExprFactory::flattenAnd(disjunct));
  }

  // Intersect across all disjuncts.
  folly::F14FastSet<ExprCP> commonSet(
      perDisjunctConjuncts[0].begin(), perDisjunctConjuncts[0].end());
  for (size_t i = 1; i < perDisjunctConjuncts.size(); ++i) {
    folly::F14FastSet<ExprCP> next(
        perDisjunctConjuncts[i].begin(), perDisjunctConjuncts[i].end());
    folly::F14FastSet<ExprCP> intersected;
    for (ExprCP conjunct : commonSet) {
      if (next.contains(conjunct)) {
        intersected.insert(conjunct);
      }
    }
    commonSet = std::move(intersected);
  }
  if (commonSet.empty()) {
    return false;
  }

  // Build residuals; any empty residual means that disjunct is fully
  // subsumed by `common`, so the OR is trivially true given `common`.
  ExprFactory factory(builder);
  ExprVector residualDisjuncts;
  residualDisjuncts.reserve(uniqueDisjuncts.size());
  bool subsumed = false;
  for (auto& conjuncts : perDisjunctConjuncts) {
    ExprVector remaining;
    remaining.reserve(conjuncts.size());
    for (ExprCP conjunct : conjuncts) {
      if (!commonSet.contains(conjunct)) {
        remaining.push_back(conjunct);
      }
    }
    if (remaining.empty()) {
      subsumed = true;
      break;
    }
    residualDisjuncts.push_back(factory.andAll(remaining));
  }

  // Append common in first-disjunct order to keep deterministic output.
  for (ExprCP conjunct : perDisjunctConjuncts[0]) {
    if (commonSet.contains(conjunct)) {
      common.push_back(conjunct);
    }
  }
  *residual = subsumed ? nullptr : factory.orAll(residualDisjuncts);
  return true;
}

// Returns the value of `expr` if it is a non-null boolean literal.
std::optional<bool> constantBoolean(ExprCP expr) {
  if (!expr->isLiteral()) {
    return std::nullopt;
  }
  const auto& variant = literalValue(expr);
  if (variant.isNull() || variant.kind() != velox::TypeKind::BOOLEAN) {
    return std::nullopt;
  }
  return variant.value<bool>();
}

velox::Variant typedIntegralValue(TypeCP type, int64_t value) {
  switch (type->kind()) {
    case velox::TypeKind::TINYINT:
      return velox::Variant(static_cast<int8_t>(value));
    case velox::TypeKind::SMALLINT:
      return velox::Variant(static_cast<int16_t>(value));
    case velox::TypeKind::INTEGER:
      return velox::Variant(static_cast<int32_t>(value));
    case velox::TypeKind::BIGINT:
      return velox::Variant(value);
    default:
      VELOX_UNREACHABLE();
  }
}

ExprCP makeIntegralLiteral(Builder& builder, ColumnCP column, int64_t value) {
  return builder.makeLiteral(
      typedIntegralValue(column->value().type, value), column->value().type);
}

ExprCP rangeBoundToFilter(
    Builder& builder,
    ExprFactory& factory,
    ColumnCP column,
    const Bound& bound,
    bool isLower,
    int64_t typeLimit) {
  const auto value = bound.value.value<int64_t>();
  if (bound.inclusive && value == typeLimit) {
    return nullptr;
  }
  auto* literal = makeIntegralLiteral(builder, column, value);
  if (isLower) {
    return bound.inclusive ? factory.makeGreaterThanOrEqual(column, literal)
                           : factory.makeGreaterThan(column, literal);
  }
  return bound.inclusive ? factory.makeLessThanOrEqual(column, literal)
                         : factory.makeLessThan(column, literal);
}

ExprCP nonNullDomainToFilter(
    Builder& builder,
    ExprFactory& factory,
    ColumnCP column,
    const Domain& domain,
    const Domain& nonNullValues) {
  const auto& ranges = domain.ranges();
  const bool allSingleValues =
      std::all_of(ranges.begin(), ranges.end(), [](const Range& range) {
        return range.isSingleValue();
      });
  if (allSingleValues) {
    std::vector<velox::Variant> values;
    values.reserve(ranges.size());
    for (const auto& range : ranges) {
      values.push_back(typedIntegralValue(
          column->value().type, range.low()->value.value<int64_t>()));
    }
    return factory.makeIn(column, std::move(values));
  }

  ExprVector disjuncts;
  disjuncts.reserve(ranges.size());
  const auto minimum =
      nonNullValues.ranges().front().low()->value.value<int64_t>();
  const auto maximum =
      nonNullValues.ranges().front().high()->value.value<int64_t>();
  for (const auto& range : ranges) {
    if (range.low().has_value() && range.high().has_value() &&
        range.lowInclusive() && range.highInclusive() &&
        range.low()->value.value<int64_t>() != minimum &&
        range.high()->value.value<int64_t>() != maximum) {
      disjuncts.push_back(factory.makeBetween(
          column,
          makeIntegralLiteral(
              builder, column, range.low()->value.value<int64_t>()),
          makeIntegralLiteral(
              builder, column, range.high()->value.value<int64_t>())));
      continue;
    }

    ExprVector bounds;
    if (range.low().has_value()) {
      if (auto* filter = rangeBoundToFilter(
              builder,
              factory,
              column,
              *range.low(),
              /*isLower=*/true,
              minimum)) {
        bounds.push_back(filter);
      }
    }
    if (range.high().has_value()) {
      if (auto* filter = rangeBoundToFilter(
              builder,
              factory,
              column,
              *range.high(),
              /*isLower=*/false,
              maximum)) {
        bounds.push_back(filter);
      }
    }
    VELOX_CHECK(!bounds.empty());
    disjuncts.push_back(factory.andAll(bounds));
  }
  return factory.orAll(disjuncts);
}

ExprCP domainToFilter(Builder& builder, ColumnCP column, Domain domain) {
  const auto nonNullValues = *integralTypeDomain(*column->value().type);
  const auto allValues = nonNullValues.unite(Domain::onlyNull());
  domain = domain.intersect(allValues);
  if (domain == allValues) {
    return nullptr;
  }

  ExprFactory factory(builder);
  const auto nonNullResult = domain.intersect(Domain::notNull());
  ExprCP nonNullFilter{nullptr};
  if (nonNullResult == nonNullValues) {
    nonNullFilter = factory.makeNot(factory.makeIsNull(column));
  } else if (!nonNullResult.isNone()) {
    const auto excluded = nonNullValues.subtract(nonNullResult);
    if (excluded.ranges().size() < nonNullResult.ranges().size()) {
      nonNullFilter = factory.makeNot(nonNullDomainToFilter(
          builder, factory, column, excluded, nonNullValues));
    } else {
      nonNullFilter = nonNullDomainToFilter(
          builder, factory, column, nonNullResult, nonNullValues);
    }
  }

  if (!domain.nullsAllowed()) {
    return nonNullFilter;
  }
  ExprCP nullFilter = factory.makeIsNull(column);
  return nonNullFilter == nullptr ? nullFilter
                                  : factory.makeOr(nullFilter, nonNullFilter);
}

} // namespace

namespace {

// Returns the result of `rand() <op> threshold` when every value of `rand()`
// gives the same result, or nullopt.
std::optional<bool> randomComparisonResult(
    Name op,
    const velox::Variant& threshold,
    const FunctionNames& names) {
  if (threshold.isNull()) {
    return std::nullopt;
  }
  const double value = threshold.value<double>();
  if (value >= 1) {
    // Every value of rand() is below 'value'.
    if (op == names.lt || op == names.lte) {
      return true;
    }
    if (op == names.gt || op == names.gte) {
      return false;
    }
  } else if (value < 0 || (value == 0 && (op == names.lt || op == names.gte))) {
    // Every value of rand() is at or above 'value'.
    if (op == names.gt || op == names.gte) {
      return true;
    }
    if (op == names.lt || op == names.lte) {
      return false;
    }
  }
  return std::nullopt;
}

// Folds a comparison of `rand()` with a literal to TRUE or FALSE when every
// value of `rand()` gives the same result: `rand() < 0` is FALSE, `rand() < 1`
// is TRUE. Otherwise returns 'expr' unchanged.
ExprCP tryFoldRandomComparison(Builder& builder, ExprCP expr) {
  if (!expr->isCall()) {
    return expr;
  }
  const auto* comparison = expr->as<Call>();
  const auto& args = comparison->args();
  if (args.size() != 2 || !args[0]->isCall() || !args[1]->isLiteral()) {
    return expr;
  }
  const auto& names = builder.functionNames();
  const auto* randomCall = args[0]->as<Call>();
  if (randomCall->name() != names.random || !randomCall->args().empty()) {
    return expr;
  }
  const auto result =
      randomComparisonResult(comparison->name(), literalValue(args[1]), names);
  return result.has_value() ? builder.makeBoolean(*result) : expr;
}

// Returns whether 'name' over 'args' is `x BETWEEN c AND c`, whose canonical
// form is `x = c`. Literals are interned, so equal bounds are one object.
bool isSingleValueBetween(
    const FunctionNames& names,
    Name name,
    const ExprVector& args) {
  return name == names.between && args.size() == 3 &&
      args[1]->is(PlanType::kLiteralExpr) && args[1] == args[2];
}

} // namespace

ExprCP ExprSimplifier::simplify(ExprCP expr) {
  if (const auto it = simplified_.find(expr); it != simplified_.end()) {
    return it->second;
  }

  const ExprCP original = expr;
  if (expr->isCall()) {
    const auto* call = expr->as<Call>();
    if (call->name() == SpecialFormCallNames::kIf ||
        call->name() == SpecialFormCallNames::kSwitch ||
        call->name() == SpecialFormCallNames::kCase) {
      expr = simplifyConditional(call);
      expr = tryFoldConjunct(tryFoldConstant(expr));
      simplified_.emplace(original, expr);
      return expr;
    }
    const bool isCoalesce = call->name() == SpecialFormCallNames::kCoalesce;
    ExprVector args;
    args.reserve(call->args().size());
    bool changed = false;
    for (ExprCP arg : call->args()) {
      ExprCP simplified = simplify(arg);
      changed |= simplified != arg;
      // A null argument of coalesce never supplies the result.
      if (isCoalesce && isConstantNull(simplified)) {
        changed = true;
        continue;
      }
      args.push_back(simplified);
    }
    if (isCoalesce && args.size() <= 1) {
      expr = args.empty() ? exprFactory_.makeNull(call->value().type) : args[0];
    } else if (
        auto values = call->name() == SpecialFormCallNames::kIn
            ? literalInValues(args)
            : std::nullopt) {
      // A list of literals takes ExprFactory::makeIn's form.
      expr = exprFactory_.makeIn(args[0], std::move(*values));
    } else if (isSingleValueBetween(
                   builder_.functionNames(), call->name(), args)) {
      expr = ExprFactory(builder_).makeEq(args[0], args[1]);
    } else if (changed) {
      expr = exprFactory_.rebuildCall(call, std::move(args));
    }
  } else if (expr->is(PlanType::kLambdaExpr)) {
    const auto* lambda = expr->as<Lambda>();
    ExprCP body = simplify(lambda->body());
    if (body != lambda->body()) {
      expr = exprFactory_.rebuildLambda(lambda, body);
    }
  }
  if (ExprCP rewritten = tryRewrite(expr)) {
    expr = simplify(rewritten);
  } else if (ExprCP field = tryFoldRowField(expr)) {
    expr = field;
  } else if (ExprCP fieldEqualities = tryExpandRowEquality(expr)) {
    expr = simplify(fieldEqualities);
  } else {
    expr = tryFoldConjunct(
        tryFoldRandomComparison(builder_, tryFoldConstant(expr)));
  }
  simplified_.emplace(original, expr);
  return expr;
}

namespace {
// Returns whether a literal IF or SWITCH condition selects its result, or
// std::nullopt if 'condition' is not a literal. NULL selects nothing.
std::optional<bool> tryBooleanLiteral(ExprCP condition) {
  if (!condition->isLiteral()) {
    return std::nullopt;
  }
  return constantBoolean(condition).value_or(false);
}

// Compiles 'expr' and returns its value when the compiler folds it to a
// constant. Returns nullptr otherwise, and when evaluating constant arguments
// fails (e.g. division by zero, invalid cast), so the error surfaces at
// execution.
velox::VectorPtr tryEvaluateConstant(
    velox::core::ExpressionEvaluator& evaluator,
    const velox::core::TypedExprPtr& expr) {
  try {
    auto exprSet = evaluator.compile(expr);
    const auto& first = *exprSet->exprs().front();
    if (!first.isConstant()) {
      return nullptr;
    }
    return static_cast<const velox::exec::ConstantExpr&>(first).value();
  } catch (const velox::VeloxException&) {
    return nullptr;
  }
}

// Returns whether CASE's literal 'subject' equals its literal 'when' value, or
// std::nullopt if either is not a literal or the comparison does not fold.
// NULL equals nothing.
std::optional<bool> tryMatchConstants(
    velox::core::ExpressionEvaluator& evaluator,
    Name equality,
    ExprCP subject,
    ExprCP when) {
  if (!subject->isLiteral() || !when->isLiteral()) {
    return std::nullopt;
  }

  // A Variant does not carry its full type, so compare with the registered
  // equality function.
  ExprEmitter emitter{evaluator.pool()};
  const auto result = tryEvaluateConstant(
      evaluator,
      std::make_shared<velox::core::CallTypedExpr>(
          velox::BOOLEAN(),
          std::string{equality},
          emitter.toTypedExpr(subject),
          emitter.toTypedExpr(when)));
  if (result == nullptr) {
    return std::nullopt;
  }
  return !result->isNullAt(0) &&
      result->as<velox::SimpleVector<bool>>()->valueAt(0);
}
} // namespace

ExprCP ExprSimplifier::simplifyConditional(const Call* call) {
  const auto& inputs = call->args();
  const bool isCase = call->name() == SpecialFormCallNames::kCase;

  // CASE starts with its subject, which every row evaluates.
  ExprVector args;
  args.reserve(inputs.size());
  const size_t firstWhen{isCase ? 1UL : 0UL};
  if (isCase) {
    args.push_back(simplify(inputs[0]));
  }

  const size_t numCases{(inputs.size() - firstWhen) / 2};
  ExprCP elseResult{nullptr};
  for (size_t i = 0; i < numCases; ++i) {
    const size_t index{firstWhen + 2 * i};
    ExprCP when = simplify(inputs[index]);
    const auto selected = isCase
        ? tryMatchConstants(
              evaluator_, builder_.functionNames().equality, args[0], when)
        : tryBooleanLiteral(when);
    if (selected.has_value()) {
      if (!selected.value()) {
        continue;
      }

      elseResult = simplify(inputs[index + 1]);
      break;
    }

    args.push_back(when);
    args.push_back(simplify(inputs[index + 1]));
  }

  if (elseResult == nullptr) {
    elseResult = (inputs.size() - firstWhen) % 2 == 1
        ? simplify(inputs.back())
        : exprFactory_.makeNull(call->value().type);
  }

  if (args.size() == firstWhen) {
    return elseResult;
  }
  args.push_back(elseResult);
  return exprFactory_.rebuildCall(call, std::move(args));
}

namespace {

// Returns whether 'expr' cannot produce NULL when 'nonNullColumns' are
// non-null. 'known' holds the answer for each COALESCE already visited; a chain
// of COALESCEs that each read the previous one twice is reached through many
// paths.
bool isKnownNonNull(
    ExprCP expr,
    const PlanObjectSet& nonNullColumns,
    folly::F14FastMap<ExprCP, bool>& known) {
  if (expr->is(PlanType::kColumnExpr)) {
    return nonNullColumns.contains(expr);
  }
  if (expr->isLiteral()) {
    return !literalValue(expr).isNull();
  }
  if (!expr->isCall(SpecialFormCallNames::kCoalesce)) {
    return false;
  }
  if (const auto it = known.find(expr); it != known.end()) {
    return it->second;
  }
  const bool result =
      std::ranges::any_of(expr->as<Call>()->args(), [&](ExprCP argument) {
        return isKnownNonNull(argument, nonNullColumns, known);
      });
  known.emplace(expr, result);
  return result;
}

// Simplifies expressions using columns known to be non-null: COALESCE stops at
// its first non-null argument, `x IS NULL` is false for a non-null `x`, and
// `x = x` is true for a non-null, deterministic `x` of a primitive type.
class NonNullSimplifier : public ExprRewriter<> {
 public:
  NonNullSimplifier(Builder& builder, const PlanObjectSet& nonNullColumns)
      : ExprRewriter{builder}, nonNullColumns_{nonNullColumns} {}

 protected:
  ExprCP rewriteCall(CallCP call, NoContext& context) override {
    ExprCP rewritten = ExprRewriter::rewriteCall(call, context);
    if (!rewritten->isCall()) {
      return rewritten;
    }
    return simplifyCall(rewritten->as<Call>());
  }

 private:
  // Applies the non-null rules to 'call', whose arguments are simplified.
  ExprCP simplifyCall(CallCP call) {
    const ExprVector& args = call->args();
    if (call->name() == SpecialFormCallNames::kCoalesce) {
      return simplifyCoalesce(call);
    }
    if (call->name() == builder().functionNames().isNull &&
        isKnownNonNull(args[0])) {
      return builder().makeBoolean(false);
    }
    if (call->name() == builder().functionNames().equality) {
      ExprCP lhs = args[0];
      ExprCP rhs = args[1];
      // A complex value can hold NULL elements, which make its equality NULL.
      if (lhs == rhs && lhs->value().type->isPrimitiveType() &&
          !lhs->containsNonDeterministic() && isKnownNonNull(lhs)) {
        return builder().makeBoolean(true);
      }
    }
    return call;
  }

  // Drops the NULL arguments of 'call', which never supply the result, and the
  // arguments after the first one known to be non-null. A COALESCE of one
  // argument is that argument.
  ExprCP simplifyCoalesce(CallCP call) {
    ExprVector args;
    for (ExprCP arg : call->args()) {
      if (isConstantNull(arg)) {
        continue;
      }
      args.push_back(arg);
      if (isKnownNonNull(arg)) {
        break;
      }
    }
    if (args.size() <= 1) {
      return args.empty() ? factory().makeNull(call->value().type)
                          : args.front();
    }
    if (args.size() == call->args().size()) {
      return call;
    }
    return factory().rebuildCall(call, std::move(args));
  }

  bool isKnownNonNull(ExprCP expr) {
    return optimizer::isKnownNonNull(expr, nonNullColumns_, known_);
  }

  const PlanObjectSet& nonNullColumns_;
  folly::F14FastMap<ExprCP, bool> known_;
};

} // namespace

bool ExprSimplifier::isKnownNonNull(
    ExprCP expr,
    const PlanObjectSet& nonNullColumns) const {
  folly::F14FastMap<ExprCP, bool> known;
  return optimizer::isKnownNonNull(expr, nonNullColumns, known);
}

ExprCP ExprSimplifier::simplify(
    ExprCP expr,
    const PlanObjectSet& nonNullColumns) const {
  return NonNullSimplifier{builder_, nonNullColumns}.rewrite(expr);
}

ExprCP ExprSimplifier::withNullColumns(
    ExprCP expr,
    const PlanObjectSet& nullColumns) {
  ColumnVector sources;
  ExprVector nulls;
  expr->columns().forEach<Column>([&](ColumnCP column) {
    if (nullColumns.contains(column)) {
      sources.push_back(column);
      nulls.push_back(exprFactory_.makeNull(column->value().type));
    }
  });
  return simplify(exprFactory_.substitute(expr, sources, nulls));
}

ExprCP ExprSimplifier::tryFoldConjunct(ExprCP expr) {
  if (!expr->isCall()) {
    return expr;
  }
  const auto* call = expr->as<Call>();
  const bool isAnd = call->name() == SpecialFormCallNames::kAnd;
  if (!isAnd && call->name() != SpecialFormCallNames::kOr) {
    return expr;
  }

  ExprVector remaining;
  remaining.reserve(call->args().size());
  for (ExprCP arg : call->args()) {
    const auto value = constantBoolean(arg);
    if (!value.has_value()) {
      remaining.push_back(arg);
    } else if (value.value() != isAnd) {
      // AND is false as soon as one argument is false, even if the others are
      // null or throw; OR is the mirror image.
      return arg;
    }
  }

  if (remaining.size() == call->args().size()) {
    return expr;
  }
  if (remaining.empty()) {
    return builder_.makeLiteral(
        velox::Variant(isAnd), toType(velox::BOOLEAN()));
  }
  if (remaining.size() == 1) {
    return remaining.front();
  }
  // A literal argument is never the one that determined the call's
  // cardinality, so dropping it leaves `value()` valid.
  return exprFactory_.rebuildCall(call, std::move(remaining));
}

bool ExprSimplifier::simplifyFilter(
    const ExprVector& predicates,
    ExprVector& into) {
  ExprVector flattened;
  for (ExprCP predicate : predicates) {
    for (ExprCP conjunct : ExprFactory::flattenAnd(predicate)) {
      flattened.push_back(conjunct);
    }
  }
  ExprVector candidates;
  candidates.reserve(flattened.size());
  for (ExprCP conjunct : flattened) {
    ExprCP simplified = simplify(conjunct);
    if (simplified->isLiteral()) {
      const auto& variant = literalValue(simplified);
      VELOX_CHECK_EQ(
          variant.kind(),
          velox::TypeKind::BOOLEAN,
          "Conjunct simplified to a non-boolean literal");
      if (variant.isNull() || !variant.value<bool>()) {
        return true;
      }
      // Literal `true` — drop.
      continue;
    }
    ExprCP residual = nullptr;
    if (tryFactorOr(builder_, simplified, candidates, &residual)) {
      if (residual != nullptr) {
        candidates.push_back(residual);
      }
      continue;
    }
    candidates.push_back(simplified);
  }

  struct ColumnDomain {
    Domain values;
    size_t outputIndex;
  };
  folly::F14FastMap<ColumnCP, ColumnDomain> domains;
  ExprVector surviving;
  surviving.reserve(candidates.size());
  for (ExprCP candidate : candidates) {
    if (candidate->columns().size() != 1) {
      surviving.push_back(candidate);
      continue;
    }
    const auto* column = candidate->columns().onlyObject<Column>();
    if (!integralTypeDomain(*column->value().type).has_value()) {
      surviving.push_back(candidate);
      continue;
    }
    auto domain = exprToDomain(candidate);
    if (!domain.has_value()) {
      surviving.push_back(candidate);
      continue;
    }

    auto it = domains.find(column);
    if (it == domains.end()) {
      domains.emplace(
          column, ColumnDomain{std::move(*domain), surviving.size()});
      surviving.push_back(nullptr);
    } else {
      it->second.values = it->second.values.intersect(*domain);
    }
  }

  for (const auto& [column, domain] : domains) {
    if (domain.values.isNone()) {
      return true;
    }
    surviving[domain.outputIndex] =
        domainToFilter(builder_, column, domain.values);
  }

  for (ExprCP expr : surviving) {
    if (expr != nullptr) {
      into.push_back(expr);
    }
  }
  return false;
}

ExprCP ExprSimplifier::tryRewrite(ExprCP expr) {
  if (!expr->isCall() || !expr->containsFunction(FunctionSet::kRewrite)) {
    return nullptr;
  }

  const auto* call = expr->as<Call>();
  const auto rewrites = queryCtx()->functionRegistry().rewrites(call->name());
  if (rewrites.empty()) {
    return nullptr;
  }

  for (const auto& rewrite : rewrites) {
    FunctionRegistry::ScalarRewriteResult result = rewrite(*call, exprFactory_);
    VELOX_CHECK(
        result.expr == nullptr || !result.error.has_value(),
        "A rewrite must not return both an expression and an error: {}",
        call->name());
    if (result.error.has_value()) {
      // A dialect without 'fail' keeps the call, which fails the same way.
      if (builder_.functionNames().fail == nullptr) {
        return nullptr;
      }
      return exprFactory_.makeFail(
          exprFactory_.makeLiteral(
              velox::Variant(std::move(*result.error)),
              toType(velox::VARCHAR())),
          call->value().type);
    }

    if (result.expr != nullptr) {
      VELOX_CHECK(
          result.expr != call,
          "A rewrite must not return the call unchanged: {}",
          call->name());
      VELOX_CHECK(
          result.expr->value().type == call->value().type,
          "A rewrite must keep the call's type: {}, {} -> {}",
          call->name(),
          call->value().type->toString(),
          result.expr->value().type->toString());
      return result.expr;
    }
  }
  return nullptr;
}

ExprCP ExprSimplifier::tryFoldRowField(ExprCP expr) {
  if (!expr->isCall()) {
    return nullptr;
  }
  const auto* call = expr->as<Call>();
  if (call->name() != SpecialFormCallNames::kDereference ||
      !call->args()[0]->isCall()) {
    return nullptr;
  }
  const auto* row = call->args()[0]->as<Call>();
  if (!row->isRowConstructor()) {
    return nullptr;
  }
  // A dereference selects its field by an integer literal.
  return row->args()[integerValue(&call->literalAt(1))];
}

ExprCP ExprSimplifier::tryExpandRowEquality(ExprCP expr) {
  if (!expr->isCall()) {
    return nullptr;
  }
  const auto* call = expr->as<Call>();
  if (call->name() != builder_.functionNames().equality) {
    return nullptr;
  }
  ExprCP lhs = call->args()[0];
  ExprCP rhs = call->args()[1];
  if (!lhs->isCall() || !rhs->isLiteral()) {
    return nullptr;
  }

  const auto* rowConstructor = lhs->as<Call>();
  const auto& literal = literalValue(rhs);
  if (!rowConstructor->isRowConstructor() || literal.isNull()) {
    return nullptr;
  }

  const auto& fields = rowConstructor->args();
  const auto& values = literal.row();
  const TypeCP type = rhs->value().type;
  VELOX_CHECK_EQ(fields.size(), values.size());

  ExprVector equalities;
  equalities.reserve(fields.size());
  for (size_t i = 0; i < fields.size(); ++i) {
    equalities.push_back(exprFactory_.makeEq(
        fields[i],
        exprFactory_.makeLiteral(values[i], type->childAt(i).get())));
  }
  return exprFactory_.andAll(equalities);
}

ExprCP ExprSimplifier::tryFoldConstant(ExprCP expr) {
  if (expr->isLiteral()) {
    return expr;
  }

  // A call with default null behavior (result is null whenever any argument is
  // null) folds to null if any argument is the constant null -- even when its
  // other arguments reference columns. Special forms are given
  // kNonDefaultNullBehavior unconditionally, so they are excluded.
  // `Call::functions()` aggregates the arguments' bits, so the call's own bits
  // are recomputed here.
  if (expr->isCall()) {
    const auto* call = expr->as<Call>();
    const FunctionSet ownFunctions = functionBits(
        call->name(), SpecialFormCallNames::isSpecialForm(call->name()));
    if (!ownFunctions.contains(FunctionSet::kNonDefaultNullBehavior)) {
      for (ExprCP arg : call->args()) {
        if (arg->isLiteral() && literalValue(arg).isNull()) {
          return exprFactory_.makeNull(call->value().type);
        }
      }
    }
  }

  if (!expr->columns().empty()) {
    return expr;
  }

  const auto value = tryEvaluateConstant(
      evaluator_, ExprEmitter{evaluator_.pool()}.toTypedExpr(expr));
  if (value == nullptr) {
    return expr;
  }
  return builder_.makeLiteral(value->variantAt(0), toType(value->type()));
}

velox::Variant ExprSimplifier::evaluate(ExprCP expr) {
  if (expr->isLiteral()) {
    return literalValue(expr);
  }

  VELOX_CHECK(
      expr->columns().empty(),
      "Expression to evaluate must not reference columns");

  if (emptyInput_ == nullptr) {
    emptyInput_ = std::make_shared<velox::RowVector>(
        evaluator_.pool(),
        velox::ROW({}),
        /*nulls=*/nullptr,
        /*length=*/1,
        std::vector<velox::VectorPtr>{});
  }

  auto typedExpr = ExprEmitter{evaluator_.pool()}.toTypedExpr(expr);
  auto exprSet = evaluator_.compile(typedExpr);
  velox::SelectivityVector rows(1);
  velox::VectorPtr result;
  evaluator_.evaluate(exprSet.get(), rows, *emptyInput_, result);
  return result->variantAt(0);
}

} // namespace facebook::axiom::optimizer

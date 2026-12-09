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
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "velox/common/base/Exceptions.h"
#include "velox/parse/Expressions.h"
#include "velox/parse/ExpressionsParser.h"

namespace facebook::axiom::logical_plan {

namespace {

constexpr auto kNoAlias = std::nullopt;

const folly::F14FastMap<StandardFunction, std::string_view>&
standardFunctionNames() {
  static const folly::F14FastMap<StandardFunction, std::string_view> kNames = {
      {StandardFunction::kPlus, "plus"},
      {StandardFunction::kMinus, "minus"},
      {StandardFunction::kMultiply, "multiply"},
      {StandardFunction::kDivide, "divide"},
      {StandardFunction::kModulus, "modulus"},
      {StandardFunction::kEqual, "equal"},
      {StandardFunction::kNotEqual, "not_equal"},
      {StandardFunction::kLessThan, "less_than"},
      {StandardFunction::kLessThanOrEqual, "less_than_or_equal"},
      {StandardFunction::kGreaterThan, "greater_than"},
      {StandardFunction::kGreaterThanOrEqual, "greater_than_or_equal"},
      {StandardFunction::kAnd, "and"},
      {StandardFunction::kOr, "or"},
      {StandardFunction::kNot, "not"},
      {StandardFunction::kIsNull, "is_null"},
  };
  return kNames;
}

bool isUnary(StandardFunction function) {
  return function == StandardFunction::kNot ||
      function == StandardFunction::kIsNull;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(StandardFunction, standardFunctionNames)

ExprApi ExprApi::operator+(const velox::Variant& value) const {
  return Plus(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator-(const velox::Variant& value) const {
  return Minus(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator*(const velox::Variant& value) const {
  return Multiply(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator/(const velox::Variant& value) const {
  return Divide(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator%(const velox::Variant& value) const {
  return Modulus(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator<(const velox::Variant& value) const {
  return Lt(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator<=(const velox::Variant& value) const {
  return Lte(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator>(const velox::Variant& value) const {
  return Gt(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator>=(const velox::Variant& value) const {
  return Gte(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator&&(const velox::Variant& value) const {
  return And(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator||(const velox::Variant& value) const {
  return Or(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator==(const velox::Variant& value) const {
  return Eq(expr_, Lit(value).expr());
}

ExprApi ExprApi::operator!=(const velox::Variant& value) const {
  return NEq(expr_, Lit(value).expr());
}

ExprApi ExprApi::isNull() const {
  return ExprApi{std::make_shared<const velox::core::StandardCallExpr>(
      StandardFunction::kIsNull, std::vector{expr_})};
}

ExprApi ExprApi::isNotNull() const {
  return ExprApi{std::make_shared<const velox::core::StandardCallExpr>(
      StandardFunction::kNot, std::vector{isNull().expr()})};
}

ExprApi Col(std::string_view name) {
  return ExprApi{
      std::make_shared<const velox::core::FieldAccessExpr>(
          std::string(name), kNoAlias),
      std::string(name)};
}

ExprApi Col(std::string_view name, const ExprApi& input) {
  std::vector<velox::core::ExprPtr> inputs{input.expr()};
  return ExprApi{
      std::make_shared<const velox::core::FieldAccessExpr>(
          std::string(name), kNoAlias, std::move(inputs)),
      std::string(name)};
}

ExprApi Cast(velox::TypePtr type, const ExprApi& input) {
  return ExprApi{std::make_shared<const velox::core::CastExpr>(
      type, input.expr(), /* isTryCast */ false, kNoAlias)};
}

ExprApi TryCast(velox::TypePtr type, const ExprApi& input) {
  return ExprApi{std::make_shared<const velox::core::CastExpr>(
      type, input.expr(), /* isTryCast */ true, kNoAlias)};
}

ExprApi Row(
    std::vector<std::string> names,
    const std::vector<ExprApi>& fields) {
  VELOX_CHECK_EQ(names.size(), fields.size(), "ROW must name each field");
  std::vector<velox::core::ExprPtr> exprs;
  exprs.reserve(fields.size());
  for (const auto& field : fields) {
    exprs.push_back(field.expr());
  }
  return ExprApi{std::make_shared<velox::core::ConcatExpr>(
      std::move(names), std::move(exprs))};
}

ExprApi Lit(velox::Variant&& val) {
  auto type = val.inferType();
  return ExprApi{std::make_shared<const velox::core::ConstantExpr>(
      std::move(type), std::move(val), kNoAlias)};
}

ExprApi Lit(velox::Variant&& val, velox::TypePtr type) {
  return ExprApi{std::make_shared<const velox::core::ConstantExpr>(
      std::move(type), std::move(val), kNoAlias)};
}

ExprApi Lit(const velox::Variant& val) {
  auto type = val.inferType();
  return ExprApi{std::make_shared<const velox::core::ConstantExpr>(
      std::move(type), val, kNoAlias)};
}

ExprApi Lit(const velox::Variant& val, velox::TypePtr type) {
  return ExprApi{std::make_shared<const velox::core::ConstantExpr>(
      std::move(type), val, kNoAlias)};
}

ExprApi NullLit(velox::TypePtr type) {
  auto value = velox::Variant::null(type->kind());
  return Lit(std::move(value), std::move(type));
}

ExprApi Call(std::string name, const std::vector<ExprApi>& args) {
  std::vector<velox::core::ExprPtr> argExpr;
  argExpr.reserve(args.size());
  for (auto& arg : args) {
    argExpr.push_back(arg.expr());
  }
  return ExprApi{std::make_shared<const velox::core::CallExpr>(
      std::move(name), std::move(argExpr), kNoAlias)};
}

ExprApi Lambda(std::vector<std::string> names, const ExprApi& body) {
  return ExprApi{
      std::make_shared<velox::core::LambdaExpr>(std::move(names), body.expr())};
}

ExprApi Subquery(std::shared_ptr<const LogicalPlanNode> subquery) {
  VELOX_CHECK_NOT_NULL(subquery);
  VELOX_CHECK_LE(1, subquery->outputType()->size());

  const auto& name = subquery->outputType()->nameOf(0);
  const auto expr =
      std::make_shared<velox::core::SubqueryExpr>(std::move(subquery));
  if (name.empty()) {
    return {expr};
  }
  return {expr, name};
}

ExprApi Exists(const ExprApi& input) {
  return ExprApi{std::make_shared<velox::core::CallExpr>(
      "exists", std::vector<velox::core::ExprPtr>{input.expr()}, kNoAlias)};
}

ExprApi Placeholder(velox::TypePtr type, int32_t position) {
  return ExprApi{std::make_shared<velox::core::PlaceholderExpr>(
      std::move(type), position, std::nullopt)};
}

ExprApi MetadataRowCount() {
  return ExprApi{std::make_shared<velox::core::SpecialFormAggCallExpr>(
      SpecialAggregateKind::kMetadataRowCount,
      std::vector<velox::core::ExprPtr>{},
      /*allowFallback=*/false)};
}

ExprApi MetadataNullCount(const ExprApi& input) {
  return ExprApi{std::make_shared<velox::core::SpecialFormAggCallExpr>(
      SpecialAggregateKind::kMetadataNullCount,
      std::vector<velox::core::ExprPtr>{input.expr()},
      /*allowFallback=*/false)};
}

ExprApi MetadataNonNullCount(const ExprApi& input) {
  return ExprApi{std::make_shared<velox::core::SpecialFormAggCallExpr>(
      SpecialAggregateKind::kMetadataNonNullCount,
      std::vector<velox::core::ExprPtr>{input.expr()},
      /*allowFallback=*/false)};
}

ExprApi DuckSql(const std::string& sql) {
  return ExprApi{velox::parse::DuckSqlExpressionsParser().parseExpr(sql)};
}

ExprApi Ordinality() {
  return Lit(true);
}

ExprApi ExprApi::unnestAs(std::vector<std::string> aliases) const {
  VELOX_USER_CHECK(!aliases.empty(), "UNNEST aliases must not be empty.");
  VELOX_USER_CHECK(
      !expr_->is(velox::core::IExpr::Kind::kWindow),
      "UNNEST cannot be combined with OVER: {}",
      expr_->toString());
  return ExprApi(expr_, alias_, std::move(aliases));
}

ExprApi ExprApi::over(const WindowSpec& windowSpec) const {
  VELOX_USER_CHECK(
      expr_->is(velox::core::IExpr::Kind::kCall),
      "OVER can only be applied to a plain function call: {}",
      expr_->toString());

  auto* call = expr_->as<velox::core::CallExpr>();

  std::vector<velox::core::ExprPtr> partitionKeys;
  partitionKeys.reserve(windowSpec.partitionKeys().size());
  for (const auto& key : windowSpec.partitionKeys()) {
    partitionKeys.push_back(key.expr());
  }

  std::vector<velox::core::SortKey> orderByKeys;
  orderByKeys.reserve(windowSpec.orderByKeys().size());
  for (const auto& key : windowSpec.orderByKeys()) {
    orderByKeys.push_back({key.expr.expr(), key.ascending, key.nullsFirst});
  }

  return ExprApi(
      std::make_shared<velox::core::WindowCallExpr>(
          call->name(),
          call->inputs(),
          std::move(partitionKeys),
          std::move(orderByKeys),
          windowSpec.frame(),
          windowSpec.isIgnoreNulls()),
      alias_);
}

namespace {

// Returns the AggregateCallExpr if the expression is one, or nullptr.
const velox::core::AggregateCallExpr* asAggregate(
    const velox::core::ExprPtr& expr) {
  if (expr->is(velox::core::IExpr::Kind::kAggregate)) {
    return expr->as<velox::core::AggregateCallExpr>();
  }
  return nullptr;
}

} // namespace

ExprApi ExprApi::distinct() const {
  VELOX_USER_CHECK(
      expr_->is(velox::core::IExpr::Kind::kCall) ||
          expr_->is(velox::core::IExpr::Kind::kAggregate),
      "DISTINCT can only be applied to a function call: {}",
      expr_->toString());
  VELOX_USER_CHECK(
      !expr_->is(velox::core::IExpr::Kind::kWindow),
      "DISTINCT cannot be combined with OVER: {}",
      expr_->toString());

  auto* agg = asAggregate(expr_);
  VELOX_USER_CHECK(
      !agg || !agg->isDistinct(),
      "DISTINCT already specified: {}",
      expr_->toString());

  velox::core::ExprPtr filter;
  std::vector<velox::core::SortKey> orderBy;
  if (agg) {
    filter = agg->filter();
    orderBy = agg->orderBy();
  }

  auto* call = expr_->as<velox::core::CallExpr>();
  return ExprApi(
      std::make_shared<velox::core::AggregateCallExpr>(
          call->name(),
          call->inputs(),
          /*distinct=*/true,
          std::move(filter),
          std::move(orderBy)),
      alias_);
}

ExprApi ExprApi::filter(const ExprApi& filterExpr) const {
  VELOX_USER_CHECK(
      expr_->is(velox::core::IExpr::Kind::kCall) ||
          expr_->is(velox::core::IExpr::Kind::kAggregate),
      "FILTER can only be applied to a function call: {}",
      expr_->toString());
  VELOX_USER_CHECK(
      !expr_->is(velox::core::IExpr::Kind::kWindow),
      "FILTER cannot be combined with OVER: {}",
      expr_->toString());

  auto* agg = asAggregate(expr_);
  VELOX_USER_CHECK(
      !agg || agg->filter() == nullptr,
      "FILTER already specified: {}",
      expr_->toString());

  bool distinct = agg ? agg->isDistinct() : false;
  std::vector<velox::core::SortKey> orderBy;
  if (agg) {
    orderBy = agg->orderBy();
  }

  auto* call = expr_->as<velox::core::CallExpr>();
  return ExprApi(
      std::make_shared<velox::core::AggregateCallExpr>(
          call->name(),
          call->inputs(),
          distinct,
          filterExpr.expr(),
          std::move(orderBy)),
      alias_);
}

ExprApi ExprApi::sortBy(const std::vector<SortKey>& keys) const {
  VELOX_USER_CHECK(
      expr_->is(velox::core::IExpr::Kind::kCall) ||
          expr_->is(velox::core::IExpr::Kind::kAggregate),
      "ORDER BY can only be applied to a function call: {}",
      expr_->toString());
  VELOX_USER_CHECK(
      !expr_->is(velox::core::IExpr::Kind::kWindow),
      "ORDER BY cannot be combined with OVER: {}",
      expr_->toString());

  auto* agg = asAggregate(expr_);
  VELOX_USER_CHECK(
      !agg || agg->orderBy().empty(),
      "ORDER BY already specified: {}",
      expr_->toString());

  // Convert SortKey (ExprApi-level) to velox::core::SortKey
  // (IExpr-level).
  std::vector<velox::core::SortKey> sortKeys;
  sortKeys.reserve(keys.size());
  for (const auto& key : keys) {
    sortKeys.push_back({key.expr.expr(), key.ascending, key.nullsFirst});
  }

  bool distinct = agg ? agg->isDistinct() : false;
  velox::core::ExprPtr filter;
  if (agg) {
    filter = agg->filter();
  }

  auto* call = expr_->as<velox::core::CallExpr>();
  return ExprApi(
      std::make_shared<velox::core::AggregateCallExpr>(
          call->name(),
          call->inputs(),
          distinct,
          std::move(filter),
          std::move(sortKeys)),
      alias_);
}

namespace {

velox::core::WindowCallExpr::Frame makeFrame(
    velox::core::WindowCallExpr::WindowType type,
    velox::core::WindowCallExpr::BoundType startType,
    std::optional<ExprApi> startValue,
    velox::core::WindowCallExpr::BoundType endType,
    std::optional<ExprApi> endValue) {
  return {
      type,
      startType,
      startValue ? startValue->expr() : nullptr,
      endType,
      endValue ? endValue->expr() : nullptr,
  };
}

} // namespace

WindowSpec& WindowSpec::rows(
    velox::core::WindowCallExpr::BoundType startType,
    std::optional<ExprApi> startValue,
    velox::core::WindowCallExpr::BoundType endType,
    std::optional<ExprApi> endValue) {
  frame_ = makeFrame(
      velox::core::WindowCallExpr::WindowType::kRows,
      startType,
      std::move(startValue),
      endType,
      std::move(endValue));
  return *this;
}

WindowSpec& WindowSpec::range(
    velox::core::WindowCallExpr::BoundType startType,
    std::optional<ExprApi> startValue,
    velox::core::WindowCallExpr::BoundType endType,
    std::optional<ExprApi> endValue) {
  frame_ = makeFrame(
      velox::core::WindowCallExpr::WindowType::kRange,
      startType,
      std::move(startValue),
      endType,
      std::move(endValue));
  return *this;
}

WindowSpec& WindowSpec::groups(
    velox::core::WindowCallExpr::BoundType startType,
    std::optional<ExprApi> startValue,
    velox::core::WindowCallExpr::BoundType endType,
    std::optional<ExprApi> endValue) {
  frame_ = makeFrame(
      velox::core::WindowCallExpr::WindowType::kGroups,
      startType,
      std::move(startValue),
      endType,
      std::move(endValue));
  return *this;
}

} // namespace facebook::axiom::logical_plan

namespace facebook::velox::core {

using axiom::logical_plan::StandardFunction;
using axiom::logical_plan::StandardFunctionName;

StandardCallExpr::StandardCallExpr(
    StandardFunction function,
    std::vector<ExprPtr> inputs,
    std::optional<std::string> alias)
    : CallExpr(
          std::string(StandardFunctionName::toName(function)),
          std::move(inputs),
          std::move(alias)),
      function_{function} {
  VELOX_CHECK_EQ(
      this->inputs().size(),
      axiom::logical_plan::isUnary(function_) ? 1 : 2,
      "Wrong number of inputs to {}",
      StandardFunctionName::toName(function_));
}

std::string_view StandardCallExpr::symbol() const {
  switch (function_) {
    case StandardFunction::kPlus:
      return "+";
    case StandardFunction::kMinus:
      return "-";
    case StandardFunction::kMultiply:
      return "*";
    case StandardFunction::kDivide:
      return "/";
    case StandardFunction::kModulus:
      return "%";
    case StandardFunction::kEqual:
      return "=";
    case StandardFunction::kNotEqual:
      return "<>";
    case StandardFunction::kLessThan:
      return "<";
    case StandardFunction::kLessThanOrEqual:
      return "<=";
    case StandardFunction::kGreaterThan:
      return ">";
    case StandardFunction::kGreaterThanOrEqual:
      return ">=";
    case StandardFunction::kAnd:
      return "AND";
    case StandardFunction::kOr:
      return "OR";
    case StandardFunction::kNot:
      return "NOT";
    case StandardFunction::kIsNull:
      return "IS NULL";
  }
  VELOX_UNREACHABLE();
}

std::string StandardCallExpr::toString() const {
  std::string text;
  if (function_ == StandardFunction::kIsNull) {
    text = fmt::format("{} {}", inputAt(0)->toString(), symbol());
  } else if (function_ == StandardFunction::kNot) {
    text = fmt::format("{} {}", symbol(), inputAt(0)->toString());
  } else {
    text = fmt::format(
        "{} {} {}", inputAt(0)->toString(), symbol(), inputAt(1)->toString());
  }
  return appendAliasIfExists(fmt::format("({})", text));
}

ExprPtr StandardCallExpr::replaceInputs(std::vector<ExprPtr> newInputs) const {
  return std::make_shared<StandardCallExpr>(
      function_, std::move(newInputs), alias());
}

ExprPtr StandardCallExpr::withAlias(const std::string& alias) const {
  return std::make_shared<StandardCallExpr>(function_, inputs(), alias);
}

ExprPtr StandardCallExpr::dropAlias() const {
  return std::make_shared<StandardCallExpr>(function_, inputs(), std::nullopt);
}

bool StandardCallExpr::operator==(const IExpr& other) const {
  const auto* otherCall = other.as<StandardCallExpr>();
  return otherCall != nullptr && function_ == otherCall->function_ &&
      compareAliasAndInputs(other);
}

size_t StandardCallExpr::localHash() const {
  return std::hash<int>{}(static_cast<int>(function_));
}

} // namespace facebook::velox::core

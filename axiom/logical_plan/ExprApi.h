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

#include <folly/container/F14Map.h>
#include <optional>
#include <string_view>
#include "axiom/common/Enums.h"
#include "axiom/logical_plan/Expr.h"
#include "velox/parse/Expressions.h"
#include "velox/parse/IExpr.h"
#include "velox/type/Variant.h"

/// Convenient API for building expression trees "by hand".
///
/// - Col(<name>) - column reference
/// - Lit(<value>) - literal value
/// - NullLit(<type>) - NULL of a type
/// - Call(<name>, arg1, arg2,...) - function call; supports zero or more
/// argumnts
/// - Cast(<type>, arg) - cast expression
/// - Lambda({<args>}, <body>) - lambda expression
/// - Subquery(<plan>) - correlated (or not) subquery expression
/// - Placeholder(<type>, <position>) - value bound when the plan is optimized
///
/// The API supports basic arithmetic, comparison and logical operators:
/// - Col("a") + Col("b")
/// - Col("a") * 10
/// - Col("a") < 0
///
/// Each operator, and isNull(), becomes a call of a StandardFunction. The
/// resolver replaces it with the dialect's function, named in
/// PlanBuilder::Context::standardFunctionNames:
///
///   a + b    kPlus                a < b    kLessThan
///   a - b    kMinus               a <= b   kLessThanOrEqual
///   a * b    kMultiply            a > b    kGreaterThan
///   a / b    kDivide              a >= b   kGreaterThanOrEqual
///   a % b    kModulus             a && b   kAnd
///   a == b   kEqual               a || b   kOr
///   a != b   kNotEqual            a.isNull()   kIsNull
///                                 a.isNotNull()  kNot(kIsNull)

namespace facebook::axiom::logical_plan {

class LogicalPlanNode;
using LogicalPlanNodePtr = std::shared_ptr<const LogicalPlanNode>;

struct SortKey;
class WindowSpec;

/// A function the ExprApi operators build calls of, which keeps expressions
/// independent of the dialect until they are resolved. A dialect names each
/// function it has. kAnd and kOr resolve to special forms, and a dialect may
/// lack kNotEqual: see PlanBuilder::Context::standardFunctionNames.
enum class StandardFunction {
  kPlus,
  kMinus,
  kMultiply,
  kDivide,
  kModulus,
  kEqual,
  kNotEqual,
  kLessThan,
  kLessThanOrEqual,
  kGreaterThan,
  kGreaterThanOrEqual,
  kAnd,
  kOr,
  kNot,
  kIsNull,
};

AXIOM_DECLARE_ENUM_NAME(StandardFunction)

/// A dialect's function names for StandardFunctions. See
/// PlanBuilder::Context::standardFunctionNames.
using StandardFunctionNames = folly::F14FastMap<StandardFunction, std::string>;

} // namespace facebook::axiom::logical_plan
namespace facebook::velox::core {

// A scalar, possibly correlated, subquery expression.
class SubqueryExpr : public core::IExpr {
 public:
  // @param subquery A plan tree that produces a single column.
  explicit SubqueryExpr(axiom::logical_plan::LogicalPlanNodePtr subquery)
      : IExpr(IExpr::Kind::kSubquery, {}), subquery_(std::move(subquery)) {}

  const axiom::logical_plan::LogicalPlanNodePtr& subquery() const {
    return subquery_;
  }

  std::string toString() const override {
    return "<subquery>";
  }

  ExprPtr replaceInputs(std::vector<ExprPtr> newInputs) const override {
    VELOX_CHECK_EQ(newInputs.size(), 0);
    return std::make_shared<SubqueryExpr>(subquery_);
  }

  ExprPtr dropAlias() const final {
    return std::make_shared<SubqueryExpr>(subquery_);
  }

  bool operator==(const IExpr& other) const override {
    // Checked cast, not just the kind: a dialect may define another
    // Kind::kSubquery expression, such as a placeholder for a subquery it has
    // yet to plan.
    const auto* otherSubquery = other.as<SubqueryExpr>();
    if (otherSubquery == nullptr) {
      return false;
    }

    // Compare the subquery plan pointers. Two SubqueryExprs are equal if they
    // reference the same logical plan node.
    return subquery_ == otherSubquery->subquery_ &&
        compareAliasAndInputs(other);
  }

 protected:
  size_t localHash() const override {
    // Hash the pointer to the logical plan node
    return std::hash<axiom::logical_plan::LogicalPlanNodePtr>{}(subquery_);
  }

 private:
  const axiom::logical_plan::LogicalPlanNodePtr subquery_;
};

/// Untyped carrier for a metadata-answerable aggregate. Subclasses
/// AggregateCallExpr so it flows through aggregate detection and type
/// resolution as an ordinary aggregate; ExprResolver recognizes it by type and
/// produces an axiom::logical_plan::SpecialFormAggExpr. 'allowFallback' says
/// whether the optimizer may count the data when metadata cannot answer it.
class SpecialFormAggCallExpr : public AggregateCallExpr {
 public:
  /// 'name' is the dialect-supplied name for the aggregate; defaults to the
  /// kind name when the caller has no better name.
  SpecialFormAggCallExpr(
      axiom::logical_plan::SpecialAggregateKind kind,
      std::vector<ExprPtr> inputs,
      bool allowFallback,
      std::optional<std::string> alias = std::nullopt,
      std::optional<std::string> name = std::nullopt)
      : AggregateCallExpr(
            name.has_value()
                ? std::move(*name)
                : std::string(
                      axiom::logical_plan::SpecialAggregateKindName::toName(
                          kind)),
            std::move(inputs),
            /*distinct=*/false,
            /*filter=*/nullptr,
            /*orderBy=*/{},
            std::move(alias)),
        specialAggregateKind_{kind},
        allowFallback_{allowFallback} {}

  axiom::logical_plan::SpecialAggregateKind specialAggregateKind() const {
    return specialAggregateKind_;
  }

  bool allowFallback() const {
    return allowFallback_;
  }

  ExprPtr replaceInputs(std::vector<ExprPtr> newInputs) const override {
    return std::make_shared<SpecialFormAggCallExpr>(
        specialAggregateKind_,
        std::move(newInputs),
        allowFallback_,
        alias(),
        name());
  }

  ExprPtr withAlias(const std::string& alias) const override {
    return std::make_shared<SpecialFormAggCallExpr>(
        specialAggregateKind_, inputs(), allowFallback_, alias, name());
  }

  ExprPtr dropAlias() const override {
    return std::make_shared<SpecialFormAggCallExpr>(
        specialAggregateKind_, inputs(), allowFallback_, std::nullopt, name());
  }

  bool operator==(const IExpr& other) const override {
    const auto* casted = dynamic_cast<const SpecialFormAggCallExpr*>(&other);
    if (casted == nullptr) {
      return false;
    }
    if (specialAggregateKind_ != casted->specialAggregateKind_ ||
        allowFallback_ != casted->allowFallback_) {
      return false;
    }
    return compareAliasAndInputs(other);
  }

 protected:
  size_t localHash() const override {
    return std::hash<int8_t>{}(static_cast<int8_t>(specialAggregateKind_));
  }

 private:
  const axiom::logical_plan::SpecialAggregateKind specialAggregateKind_;
  const bool allowFallback_;
};

/// Untyped call of a StandardFunction, built by the ExprApi operators.
/// ExprResolver replaces it with a call of the dialect's function.
///
///   Col("a") < 0   ->  StandardCallExpr(kLessThan, {a, 0})
///                  ->  a call of the dialect's less-than function
class StandardCallExpr : public CallExpr {
 public:
  StandardCallExpr(
      axiom::logical_plan::StandardFunction function,
      std::vector<ExprPtr> inputs,
      std::optional<std::string> alias = std::nullopt);

  axiom::logical_plan::StandardFunction function() const {
    return function_;
  }

  /// The symbol the function is written with in SQL, e.g. "<" or "IS NULL".
  std::string_view symbol() const;

  std::string toString() const override;

  ExprPtr replaceInputs(std::vector<ExprPtr> newInputs) const override;

  ExprPtr withAlias(const std::string& alias) const override;

  ExprPtr dropAlias() const override;

  bool operator==(const IExpr& other) const override;

 protected:
  size_t localHash() const override;

 private:
  const axiom::logical_plan::StandardFunction function_;
};

} // namespace facebook::velox::core
namespace facebook::axiom::logical_plan {
#define VELOX_MAKE_BINARY_CALLER(OutName, InName)                 \
  inline velox::core::ExprPtr OutName(                            \
      velox::core::ExprPtr left, velox::core::ExprPtr right) {    \
    return std::make_shared<const velox::core::StandardCallExpr>( \
        InName, std::vector{std::move(left), std::move(right)});  \
  }

VELOX_MAKE_BINARY_CALLER(Plus, StandardFunction::kPlus)
VELOX_MAKE_BINARY_CALLER(Minus, StandardFunction::kMinus)
VELOX_MAKE_BINARY_CALLER(Multiply, StandardFunction::kMultiply)
VELOX_MAKE_BINARY_CALLER(Divide, StandardFunction::kDivide)
VELOX_MAKE_BINARY_CALLER(Modulus, StandardFunction::kModulus)
VELOX_MAKE_BINARY_CALLER(Lt, StandardFunction::kLessThan)
VELOX_MAKE_BINARY_CALLER(Gt, StandardFunction::kGreaterThan)
VELOX_MAKE_BINARY_CALLER(Lte, StandardFunction::kLessThanOrEqual)
VELOX_MAKE_BINARY_CALLER(Gte, StandardFunction::kGreaterThanOrEqual)
VELOX_MAKE_BINARY_CALLER(Eq, StandardFunction::kEqual)
VELOX_MAKE_BINARY_CALLER(NEq, StandardFunction::kNotEqual)
VELOX_MAKE_BINARY_CALLER(And, StandardFunction::kAnd)
VELOX_MAKE_BINARY_CALLER(Or, StandardFunction::kOr)

#undef VELOX_MAKE_BINARY_CALLER

class ExprApi {
 public:
  /* implicit */ ExprApi(velox::core::ExprPtr expr)
      : expr_{std::move(expr)}, alias_{expr_->alias()} {}

  ExprApi(
      velox::core::ExprPtr expr,
      std::optional<std::string> alias,
      std::vector<std::string> unnestedAliases = {})
      : expr_{std::move(expr)},
        alias_{std::move(alias)},
        unnestedAliases_{std::move(unnestedAliases)} {}

  ExprApi(const ExprApi& other) = default;

  ExprApi(ExprApi&& other) = default;

  ExprApi& operator=(const ExprApi& other) = default;

  ExprApi& operator=(ExprApi&& other) = default;

  const velox::core::ExprPtr& expr() const {
    return expr_;
  }

  ExprApi operator+(const ExprApi& other) const {
    return Plus(expr_, other.expr_);
  }

  ExprApi operator+(const velox::Variant& value) const;

  ExprApi operator-(const ExprApi& other) const {
    return Minus(expr_, other.expr_);
  }

  ExprApi operator-(const velox::Variant& value) const;

  ExprApi operator*(const ExprApi& other) const {
    return Multiply(expr_, other.expr_);
  }

  ExprApi operator*(const velox::Variant& value) const;

  ExprApi operator/(const ExprApi& other) const {
    return Divide(expr_, other.expr_);
  }

  ExprApi operator/(const velox::Variant& value) const;

  ExprApi operator%(const ExprApi& other) const {
    return Modulus(expr_, other.expr_);
  }

  ExprApi operator%(const velox::Variant& value) const;

  ExprApi operator<(const ExprApi& other) const {
    return Lt(expr_, other.expr_);
  }

  ExprApi operator<(const velox::Variant& value) const;

  ExprApi operator<=(const ExprApi& other) const {
    return Lte(expr_, other.expr_);
  }

  ExprApi operator<=(const velox::Variant& value) const;

  ExprApi operator>(const ExprApi& other) const {
    return Gt(expr_, other.expr_);
  }

  ExprApi operator>(const velox::Variant& value) const;

  ExprApi operator>=(const ExprApi& other) const {
    return Gte(expr_, other.expr_);
  }

  ExprApi operator>=(const velox::Variant& value) const;

  ExprApi operator&&(const ExprApi& other) const {
    return And(expr_, other.expr_);
  }

  ExprApi operator&&(const velox::Variant& value) const;

  ExprApi operator||(const ExprApi& other) const {
    return Or(expr_, other.expr_);
  }

  ExprApi operator||(const velox::Variant& value) const;

  ExprApi operator==(const ExprApi& other) const {
    return Eq(expr_, other.expr_);
  }

  ExprApi operator==(const velox::Variant& value) const;

  ExprApi operator!=(const ExprApi& other) const {
    return NEq(expr_, other.expr_);
  }

  ExprApi operator!=(const velox::Variant& value) const;

  /// Returns 'this IS NULL'.
  ExprApi isNull() const;

  /// Returns 'this IS NOT NULL'.
  ExprApi isNotNull() const;

  // TODO Remove in favor of 'alias'.
  const std::optional<std::string>& name() const {
    return alias_;
  }

  const std::optional<std::string>& alias() const {
    return alias_;
  }

  const std::vector<std::string>& unnestedAliases() const {
    return unnestedAliases_;
  }

  ExprApi as(std::string_view alias) const {
    return ExprApi(expr_, std::string(alias));
  }

  ExprApi unnestAs(std::vector<std::string> aliases) const;

  template <typename... T>
  ExprApi unnestAs(T... aliases) const {
    return unnestAs(std::vector<std::string>{std::forward<T>(aliases)...});
  }

  /// Converts a function call into a window function with the given window
  /// specification. Creates a WindowCallExpr from the underlying CallExpr.
  ExprApi over(const WindowSpec& windowSpec) const;

  /// Marks the aggregate function as DISTINCT. Wraps the underlying CallExpr
  /// in an AggregateCallExpr.
  ExprApi distinct() const;

  /// Adds a FILTER (WHERE ...) clause to the aggregate function.
  ExprApi filter(const ExprApi& filterExpr) const;

  /// Adds an ORDER BY clause to the aggregate function (e.g., array_agg).
  ExprApi sortBy(const std::vector<SortKey>& keys) const;

 private:
  velox::core::ExprPtr expr_;
  std::optional<std::string> alias_;
  std::vector<std::string> unnestedAliases_;
};

ExprApi Lit(velox::Variant&& val);

ExprApi Lit(velox::Variant&& val, velox::TypePtr type);

ExprApi Lit(const velox::Variant& val);

ExprApi Lit(const velox::Variant& val, velox::TypePtr type);

/// Returns a NULL of 'type'.
ExprApi NullLit(velox::TypePtr type);

template <typename T>
inline ExprApi Lit(T&& val) {
  return Lit(velox::Variant(std::forward<T>(val)));
}

ExprApi Col(std::string_view name);

ExprApi Col(std::string_view name, const ExprApi& input);

/// A qualified column reference: the column 'name' of the relation aliased
/// 'alias', as in alias.name.
inline ExprApi QCol(std::string_view alias, std::string_view name) {
  return Col(name, Col(alias));
}

ExprApi Call(std::string name, const std::vector<ExprApi>& args);

template <typename... T>
ExprApi Call(std::string name, T... args) {
  return Call(std::move(name), std::vector<ExprApi>{std::forward<T>(args)...});
}

template <typename... T>
ExprApi In(T... args) {
  return Call("in", std::vector<ExprApi>{std::forward<T>(args)...});
}

ExprApi Cast(velox::TypePtr type, const ExprApi& input);

ExprApi TryCast(velox::TypePtr type, const ExprApi& input);

inline ExprApi Cast(velox::TypePtr type, const velox::Variant& value) {
  return Cast(std::move(type), Lit(value));
}

/// Returns a ROW whose fields are 'fields', named 'names'. 'names' and
/// 'fields' must have the same size.
ExprApi Row(std::vector<std::string> names, const std::vector<ExprApi>& fields);

ExprApi Lambda(std::vector<std::string> names, const ExprApi& body);

ExprApi Subquery(std::shared_ptr<const LogicalPlanNode> subquery);

/// Returns a placeholder of 'type' for the value at 'position', 1-based, of the
/// values the optimizer is given (see PlaceholderExpr).
ExprApi Placeholder(velox::TypePtr type, int32_t position);

ExprApi Exists(const ExprApi& input);

/// Builds a metadata row-count aggregate
/// (SpecialAggregateKind::kMetadataRowCount). Takes no arguments.
ExprApi MetadataRowCount();

/// Builds a metadata null-count aggregate
/// (SpecialAggregateKind::kMetadataNullCount) over 'input'.
ExprApi MetadataNullCount(const ExprApi& input);

/// Builds a metadata non-null-count aggregate
/// (SpecialAggregateKind::kMetadataNonNullCount) over 'input'.
ExprApi MetadataNonNullCount(const ExprApi& input);

/// Parses 'sql' into an untyped expression. The core syntax, such as literals,
/// operators and CAST, follows the DuckDB SQL dialect. Function names are kept
/// as written.
ExprApi DuckSql(const std::string& sql);

/// Placeholder for an ordinality column in unnest operations. Use with
/// ExprApi::as() to specify a custom alias.
///
///   builder.unnest(exprs, Ordinality())            // anonymous
///   builder.unnest(exprs, Ordinality().as("ord"))  // with alias
ExprApi Ordinality();

// SortKey to use with sort operation.
// e.g.
//
//  SortKey(Col("name"))                  -- name ASC
//  SortKey(Col("name"), DESC)            -- name DESC
//  SortKey(Col("name"), ASC_NULLS_LAST)  -- name ASC NULLS LAST

namespace sorting {
// Default is ASC NULLS LAST.
template <bool ascending = true, bool nullsFirst = false>
struct Order {};
} // namespace sorting

constexpr sorting::Order<true> ASC;
constexpr sorting::Order<false> DESC;

constexpr sorting::Order<true, true> ASC_NULLS_FIRST;
constexpr sorting::Order<true, false> ASC_NULLS_LAST;

constexpr sorting::Order<false, true> DESC_NULLS_FIRST;
constexpr sorting::Order<false, false> DESC_NULLS_LAST;

struct SortKey {
  template <bool ascending = true, bool nullsFirst = false>
  explicit SortKey(ExprApi input, sorting::Order<ascending, nullsFirst> = ASC)
      : expr{std::move(input)}, ascending{ascending}, nullsFirst(nullsFirst) {}

  SortKey(ExprApi input, bool ascending, bool nullsFirst)
      : expr{std::move(input)}, ascending{ascending}, nullsFirst(nullsFirst) {}

  ExprApi expr;
  bool ascending;
  bool nullsFirst;
};

/// Window specification for use with ExprApi::over(). Describes partition keys,
/// ordering, frame, and ignore nulls. Used as a parameter object — not stored
/// on ExprApi.
///
/// Usage:
///
///   auto w = WindowSpec()
///       .partitionBy({Col("dept")})
///       .orderBy({SortKey(Col("salary"), DESC)});
///
///   builder.project({
///       Col("name"),
///       Call("row_number").over(w).as("row_num"),
///   });
class WindowSpec {
 public:
  /// Specifies keys to break up the input rows into separate partitions.
  WindowSpec& partitionBy(std::vector<ExprApi> keys) {
    partitionKeys_ = std::move(keys);
    return *this;
  }

  /// Specifies the order within each partition.
  WindowSpec& orderBy(std::vector<SortKey> keys) {
    orderByKeys_ = std::move(keys);
    return *this;
  }

  /// Specifies a ROWS frame.
  WindowSpec& rows(
      velox::core::WindowCallExpr::BoundType startType,
      std::optional<ExprApi> startValue,
      velox::core::WindowCallExpr::BoundType endType,
      std::optional<ExprApi> endValue);

  /// Specifies a RANGE frame.
  WindowSpec& range(
      velox::core::WindowCallExpr::BoundType startType,
      std::optional<ExprApi> startValue,
      velox::core::WindowCallExpr::BoundType endType,
      std::optional<ExprApi> endValue);

  /// Specifies a GROUPS frame.
  WindowSpec& groups(
      velox::core::WindowCallExpr::BoundType startType,
      std::optional<ExprApi> startValue,
      velox::core::WindowCallExpr::BoundType endType,
      std::optional<ExprApi> endValue);

  /// Sets IGNORE NULLS for the window function.
  WindowSpec& ignoreNulls() {
    ignoreNulls_ = true;
    return *this;
  }

  const std::vector<ExprApi>& partitionKeys() const {
    return partitionKeys_;
  }

  const std::vector<SortKey>& orderByKeys() const {
    return orderByKeys_;
  }

  const std::optional<velox::core::WindowCallExpr::Frame>& frame() const {
    return frame_;
  }

  bool isIgnoreNulls() const {
    return ignoreNulls_;
  }

 private:
  std::vector<ExprApi> partitionKeys_;
  std::vector<SortKey> orderByKeys_;
  std::optional<velox::core::WindowCallExpr::Frame> frame_;
  bool ignoreNulls_{false};
};

} // namespace facebook::axiom::logical_plan

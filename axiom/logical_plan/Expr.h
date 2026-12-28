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

#include <algorithm>

#include <folly/Function.h>

#include "axiom/common/Enums.h"
#include "velox/common/serialization/Serializable.h"
#include "velox/type/Variant.h"

namespace facebook::axiom::logical_plan {

enum class ExprKind {
  kInputReference = 0,
  kConstant = 1,
  kCall = 2,
  kSpecialForm = 3,
  kAggregate = 4,
  kWindow = 5,
  kLambda = 6,
  kSubquery = 7,
  kSpecialFormAgg = 8,
  kPlaceholder = 9,
  kPythonCall = 10,
};

AXIOM_DECLARE_ENUM_NAME(ExprKind);

class Expr;
using ExprPtr = std::shared_ptr<const Expr>;

class ExprVisitor;
class ExprVisitorContext;
class InputReferenceExpr;
class SubqueryExpr;

/// Base class for all expressions. Every expression has a return type and zero
/// or more inputs. Leaf nodes like Constant and InputReference have no inputs.
/// Call may have many inputs.
class Expr : public velox::ISerializable {
 public:
  Expr(ExprKind kind, velox::TypePtr type, std::vector<ExprPtr> inputs)
      : kind_{kind}, type_{std::move(type)}, inputs_{std::move(inputs)} {
    VELOX_USER_CHECK_NOT_NULL(type_);
    for (const auto& input : inputs_) {
      VELOX_USER_CHECK_NOT_NULL(input);
    }
  }

  ExprKind kind() const {
    return kind_;
  }

  std::string_view kindName() const {
    return ExprKindName::toName(kind_);
  }

  const velox::TypePtr& type() const {
    return type_;
  }

  /// Convenience getter for the type kind. A shortcut for type()->kind().
  velox::TypeKind typeKind() const {
    return type_->kind();
  }

  const std::vector<ExprPtr>& inputs() const {
    return inputs_;
  }

  /// Convenience getter for the input at the specified index.
  /// A shortcut for inputs().at(index).
  const ExprPtr& inputAt(int32_t index) const {
    VELOX_USER_CHECK_GE(index, 0);
    VELOX_USER_CHECK_LT(index, inputs_.size());
    return inputs_[index];
  }

  bool isInputReference() const {
    return kind_ == ExprKind::kInputReference;
  }

  bool isConstant() const {
    return kind_ == ExprKind::kConstant;
  }

  bool isCall() const {
    return kind_ == ExprKind::kCall;
  }

  bool isSpecialForm() const {
    return kind_ == ExprKind::kSpecialForm;
  }

  bool isAggregate() const {
    return kind_ == ExprKind::kAggregate;
  }

  bool isWindow() const {
    return kind_ == ExprKind::kWindow;
  }

  bool isLambda() const {
    return kind_ == ExprKind::kLambda;
  }

  bool isSubquery() const {
    return kind_ == ExprKind::kSubquery;
  }

  bool isSpecialFormAgg() const {
    return kind_ == ExprKind::kSpecialFormAgg;
  }

  bool isPlaceholder() const {
    return kind_ == ExprKind::kPlaceholder;
  }

  bool isPythonCall() const {
    return kind_ == ExprKind::kPythonCall;
  }

  /// Returns true if the expression appears constant such that it can be
  /// evaluated without any runtime dependencies. Literals and some calls
  /// with constant inputs are constant foldable while input references,
  /// placeholders, Python calls, subqueries, and window functions are not.
  bool looksConstant() const {
    if (isConstant()) {
      return true;
    }
    if (isInputReference() || isPlaceholder() || isPythonCall()) {
      return false;
    }
    for (const auto& input : inputs_) {
      if (!input->looksConstant()) {
        return false;
      }
    }
    return true;
  }

  /// Caller must ensure this kind is correct.
  template <typename T>
  const T* as() const {
    static_assert(std::is_base_of_v<Expr, T>);
    VELOX_DCHECK_NOT_NULL(dynamic_cast<const T*>(this));
    return static_cast<const T*>(this);
  }

  virtual void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const = 0;

  /// Invokes 'visit' for each subquery nested in this expression.
  void forEachSubquery(
      folly::FunctionRef<void(const SubqueryExpr&)> visit) const;

  /// Invokes 'visit' for each reference to a column in this expression:
  /// - in its inputs;
  /// - in an aggregate's filter and ordering;
  /// - in a window's partition keys, ordering and frame bounds;
  /// - in a lambda's body, where a reference to an argument of an enclosing
  ///   lambda names no column and is skipped.
  /// A subquery's plan is not visited, so the outer columns a correlated
  /// subquery reads are not reported.
  void forEachInputReference(
      folly::FunctionRef<void(const InputReferenceExpr&)> visit) const;

  /// Returns true if two expressions are structurally equal.
  bool operator==(const Expr& other) const;

  std::string toString() const;

  /// Registers deserializers for all Expr subclasses.
  static void registerSerDe();

  /// Compares two ExprPtr values for structural equality. Either or both
  /// pointers may be null. Two nulls are considered equal; a null and a
  /// non-null are not.
  static bool equalNullableExprs(const ExprPtr& lhs, const ExprPtr& rhs);

  /// Compares two vectors of ExprPtr in order for structural equality. All
  /// elements must be non-null; null elements trigger an error. T should be
  /// Expr or its subclass.
  template <typename T>
  static bool equalExprVectors(
      const std::vector<std::shared_ptr<const T>>& lhs,
      const std::vector<std::shared_ptr<const T>>& rhs) {
    if (lhs.size() != rhs.size()) {
      return false;
    }
    for (size_t i = 0; i < lhs.size(); ++i) {
      VELOX_CHECK_NOT_NULL(lhs[i]);
      VELOX_CHECK_NOT_NULL(rhs[i]);
      if (*lhs[i] != *rhs[i]) {
        return false;
      }
    }
    return true;
  }

 protected:
  // Returns true if derived-class-specific fields are equal. Called only when
  // kind, type, and inputs already match.
  virtual bool equalTo(const Expr& other) const = 0;

  // Serializes common base fields (name, type, inputs).
  folly::dynamic serializeBase(std::string_view name) const;

  const ExprKind kind_;
  const velox::TypePtr type_;
  const std::vector<ExprPtr> inputs_;
};

/// Reference to an input column.
class InputReferenceExpr : public Expr {
 public:
  /// @param type Type of the referenced column.
  /// @param name Name of the referenced column. All names in the plan tree must
  /// be unique. Columns that are being passed through without modifications can
  /// keep their names. Two columns with the same name must represent the same
  /// data. Names cannot be empty.
  InputReferenceExpr(velox::TypePtr type, std::string name)
      : Expr{ExprKind::kInputReference, std::move(type), {}},
        name_{std::move(name)} {}

  const std::string& name() const {
    return name_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const std::string name_;
};

using InputReferenceExprPtr = std::shared_ptr<const InputReferenceExpr>;

/// Literal value.
class ConstantExpr : public Expr {
 public:
  ConstantExpr(velox::TypePtr type, std::shared_ptr<const velox::Variant> value)
      : Expr{ExprKind::kConstant, std::move(type), {}},
        value_{std::move(value)} {
    VELOX_USER_CHECK_NOT_NULL(value_);
    VELOX_USER_CHECK(
        value_->isTypeCompatible(type_),
        "Constant value doesn't match its type: {} vs. {}",
        type_->toString(),
        value_->inferType()->toString());
  }

  /// Creates a constant from 'value', inferring its type.
  static std::shared_ptr<const ConstantExpr> fromVariant(
      const velox::Variant& value) {
    return std::make_shared<ConstantExpr>(
        value.inferType(), std::make_shared<const velox::Variant>(value));
  }

  const std::shared_ptr<const velox::Variant>& value() const {
    return value_;
  }

  bool isNull() const {
    return value_->isNull();
  }

  /// Converts 'value' from type 'from' to type 'to' when the conversion leaves
  /// the value unchanged: a NULL, an integer widening (TINYINT to SMALLINT to
  /// INTEGER to BIGINT), or a ROW of those. Returns std::nullopt for any other
  /// conversion, which needs CAST semantics.
  static std::optional<velox::Variant> tryConvert(
      const velox::Variant& value,
      const velox::TypePtr& from,
      const velox::TypePtr& to);

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const std::shared_ptr<const velox::Variant> value_;
};

using ConstantExprPtr = std::shared_ptr<const ConstantExpr>;

/// A value bound when the plan is optimized: the value at 'position', 1-based,
/// of the values the optimizer is given with the plan. Not constant until
/// then, so it is never folded.
class PlaceholderExpr : public Expr {
 public:
  PlaceholderExpr(velox::TypePtr type, int32_t position)
      : Expr{ExprKind::kPlaceholder, std::move(type), {}}, position_{position} {
    VELOX_USER_CHECK_GE(position_, 1, "Placeholder position must be positive");
  }

  int32_t position() const {
    return position_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const int32_t position_;
};

/// Scalar function call.
class CallExpr : public Expr {
 public:
  /// @param type Return type of the call.
  /// @param name Name of the scalar function. Cannot be any of the special
  /// forms.
  /// @param inputs Zero or more inputs / arguments.
  CallExpr(velox::TypePtr type, std::string name, std::vector<ExprPtr> inputs);

  template <typename... T>
  CallExpr(velox::TypePtr type, std::string name, T... inputs)
      : CallExpr{
            std::move(type),
            std::move(name),
            std::vector<ExprPtr>{std::forward<ExprPtr>(inputs)...}} {}

  const std::string& name() const {
    return name_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const std::string name_;
};

using CallExprPtr = std::shared_ptr<const CallExpr>;

/// A Python function, such as a Python UDF: its code and the environment it
/// runs in.
struct PythonFunction {
  /// The function's name, for EXPLAIN and error messages.
  std::string name;

  /// The function's code: a pickle of a callable, or of a tuple whose first
  /// item is the callable, as cloudpickle writes.
  std::string pickledFunction;

  /// URI of the Python environment the function runs in, such as
  /// file:///usr/bin/python3.
  std::string environmentUri;

  /// The Python major.minor version the function was pickled with, such as
  /// 3.12.
  std::string pythonVersion;

  /// Whether the function returns the same result for the same arguments.
  bool deterministic{false};

  bool operator==(const PythonFunction& other) const = default;
};

using PythonFunctionPtr = std::shared_ptr<const PythonFunction>;

/// A call of a Python function. The function runs in a Python worker process,
/// not in Velox's expression evaluation, so the optimizer never evaluates or
/// folds it. Its inputs are its arguments.
///
///   auto classify = std::make_shared<PythonFunction>(PythonFunction{
///       .name = "classify",
///       .pickledFunction = pickled,
///       .environmentUri = "file:///usr/bin/python3",
///       .pythonVersion = "3.12",
///   });
///   std::make_shared<PythonCallExpr>(VARCHAR(), classify, text);
///
/// Invariants:
/// - 'function' is not null.
/// - The function's name, code, environment URI and Python version are not
///   empty.
class PythonCallExpr : public Expr {
 public:
  /// @param type Return type of the call.
  /// @param function The function to call.
  /// @param inputs Zero or more arguments.
  PythonCallExpr(
      velox::TypePtr type,
      PythonFunctionPtr function,
      std::vector<ExprPtr> inputs);

  template <typename... T>
  PythonCallExpr(velox::TypePtr type, PythonFunctionPtr function, T... inputs)
      : PythonCallExpr{
            std::move(type),
            std::move(function),
            std::vector<ExprPtr>{std::forward<ExprPtr>(inputs)...}} {}

  const PythonFunctionPtr& function() const {
    return function_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const PythonFunctionPtr function_;
};

using PythonCallExprPtr = std::shared_ptr<const PythonCallExpr>;

enum class SpecialForm {
  /// Logical AND. Requires two or more boolean inputs. Commutative. The result
  /// doesn’t depend on the order of inputs.
  ///
  /// AND(false, <anything>) => false
  /// AND(true, true) => true
  /// AND(true, NULL) => NULL
  /// AND(true, throws) => throws
  /// AND(NULL, throws) => throws
  ///
  /// Returns true only if all inputs evaluate to true.
  ///
  /// Returns false if at least one input evaluates to false even if some inputs
  /// return null or throw.
  ///
  /// Propagates the exception if an input throws and no other input returns
  /// false.
  ///
  /// Returns NULL if at least one input is NULL and no other input evaluates to
  /// false or throws.
  ///
  /// Stops evaluating inputs once the result is determined (e.g. an input
  /// evaluates to false).
  ///
  /// Doesn't guarantee the order in which inputs are evaluated.
  kAnd,

  /// Logical OR. Requires two or more boolean inputs. Commutative. The result
  /// doesn’t depend on the order of inputs.
  ///
  /// OR(true, <anything>) => true
  /// OR(false, true) => true
  /// OR(false, NULL) => NULL
  /// OR(false, throws) => throws
  /// OR(NULL, throws) => throws
  ///
  /// Returns false only if all inputs evaluate to false.
  ///
  /// Returns true if at least one input evaluates to true even if some inputs
  /// return null or throw.
  ///
  /// Propagates the exception if an input throws and no other input returns
  /// true.
  ///
  /// Returns NULL if at least one input is NULL and no other input evaluates to
  /// true or throws.
  ///
  /// Stops evaluating inputs once the result is determined (e.g. an input
  /// evaluates to true).
  ///
  /// Doesn't guarantee the order in which inputs are evaluated.
  kOr,

  /// Converts value of one type into another. Requires exactly one input. The
  /// input type is the source (from) type. The output type is the target (to)
  /// type.
  ///
  /// Redundant casts are not allowed. The “from" type must be different from
  /// the “to" type.
  ///
  /// The exact semantics including the set of supported conversions are
  /// implementation specific and differ between applications.
  kCast,

  /// Like CAST, but returns NULL if conversion fails. Requires exactly one
  /// input.
  ///
  /// Unlike TRY(CAST(x)), suppresses conversion failures, but propagates
  /// failures from evaluating cast input.
  ///
  /// Example:
  ///
  ///   cast(‘foo’ as integer) => Cannot cast 'foo' to INTEGER
  ///   try_cast(‘foo’ as integer) => NULL
  ///
  ///   cast(10 / 0 as double) => Division by zero
  ///   try_cast(10 / 0 as double) => Division by zero
  ///   try(cast(10 / 0 as double)) => NULL
  kTryCast,

  /// Returns the value of the input expression or NULL if input throws.
  /// Requires exactly one input.
  ///
  /// Example:
  ///
  ///   10 / 0 => Division by zero
  ///   try(10 / 0) => NULL
  kTry,

  /// Returns the value of the struct field. Requires two inputs: an expression
  /// that returns a struct (ROW type) and a constant name or index of the
  /// field. Index must be a zero-based integer.
  kDereference,

  /// Returns the first non-null value or NULL if all inputs are NULL. Requires
  /// two or more arguments. All arguments must be of the same type. Doesn’t
  /// evaluate arguments past the first non-NULL.
  kCoalesce,

  /// IF is a special case of SWITCH.
  ///
  /// IF(condition, then)
  /// IF(condition, then, else)
  ///
  /// Takes 2 or 3 inputs: boolean condition, “then" clause, optional “else"
  /// clause. Returns the results of evaluating the "then" clause if the
  /// condition evaluates to true. Otherwise, returns the results of evaluating
  /// the "else" clause or NULL if "else" clause is not specified.
  ///
  /// The types of “then" and “else" clauses must be the same and match the
  /// output type of IF.
  ///
  /// Evaluates “then" expression only on rows that pass “condition". Evaluates
  /// “else" expression only on rows that do not pass “condition".
  kIf,

  /// case
  ///   when condition then result
  ///   [when ...]
  ///   [else result]
  /// end
  ///
  /// Takes two or more inputs: condition1, then1, condition2, then2,.. else.
  ///
  /// Condition inputs must be boolean expressions. Else clause is optional.
  /// Types of all the then clauses and the else clause must be the same and
  /// match the output of SWITCH.
  ///
  /// Evaluates each boolean condition from left to right until one is true and
  /// returns the result of evaluating the corresponding then clause. If no
  /// conditions are true, returns the result of evaluating the else clause or
  /// NULL if the else clause is not specified.
  kSwitch,

  /// case subject
  ///   when value then result
  ///   [when ...]
  ///   [else result]
  /// end
  ///
  /// Takes three or more inputs: subject, value1, then1, value2, then2,..
  /// else.
  ///
  /// The subject and all WHEN values must have the same type. Types of all the
  /// then clauses and the else clause must be the same and match the output of
  /// CASE. Else clause is optional.
  ///
  /// Evaluates the subject once per row, then compares it with each WHEN value
  /// from left to right until one is equal and returns the result of
  /// evaluating the corresponding then clause. If none is equal, returns the
  /// result of evaluating the else clause or NULL if the else clause is not
  /// specified.
  kCase,

  kStar,

  /// Implements the SQL IN operator to check if a single value exists in a
  /// subquery result or in a list of constants.
  ///
  /// Subquery:
  /// Takes exactly two inputs:
  /// - First input: The expression to check, which is a single value.
  /// - Second input: A SubqueryExpr representing the results to search in,
  /// which returns one column and has the same type as the first input.
  ///
  /// List of constants:
  /// Takes two or more inputs:
  /// - First input: The expression to check, which is a single value.
  /// - Additional inputs: Constants to check against the first input.
  ///
  /// Example:
  ///   x IN (SELECT y FROM table)
  ///   x IN (1, 2, 3)
  kIn,

  /// Tests whether a subquery returns any rows.
  /// Corresponds to the SQL EXISTS operator. Takes exactly one input:
  /// - A SubqueryExpr representing the subquery to evaluate
  ///
  /// Returns TRUE if the subquery returns at least one row, regardless of the
  /// values.
  /// Returns FALSE if the subquery returns no rows.
  ///
  /// Example:
  ///   EXISTS (SELECT * FROM table WHERE condition)
  kExists,

  /// NULLIF(value, comparand). Returns NULL if value equals comparand,
  /// otherwise returns value.
  ///
  /// Takes exactly 3 inputs: value, comparand, and a null literal whose type
  /// is the common supertype used for comparison. The return type is the type
  /// of value.
  ///
  /// Example:
  ///   NULLIF(x, 0) => NULL if x = 0, else x
  kNullIf,

  /// Represents IN with the list held as one ARRAY constant. The result
  /// matches kIn with the same values as a list, including for NULLs. The
  /// resolver builds it from an IN whose list holds only literals.
  ///
  /// Takes exactly two inputs:
  /// - First input: The expression to check, a single value of type T.
  /// - Second input: The values to check against: a ConstantExpr of type
  /// ARRAY(T) that is neither NULL nor empty.
  ///
  /// Example:
  ///   x IN (1, 2, 3) => IN_ARRAY(x, [1, 2, 3])
  kInArray,

  /// Builds a ROW with one field per input. The output type is a ROW whose
  /// field types are the input types, in order.
  ///
  /// Example:
  ///   ROW(1, 'a') => ROW_CONSTRUCTOR(1, 'a')
  kRowConstructor,
};

AXIOM_DECLARE_ENUM_NAME(SpecialForm)

/// SpecialFormExpr is similar to CallExpr, but has different semantics.
/// CallExpr represents a function call. It is executed by evaluating all
/// arguments first, then evaluating the function. Special form may have short
/// circuit behavior where not all arguments are evaluated all the time.
/// Special form may produce a result even if some arguments raised an error
/// during evaluation. Each special form has its own special semantic, hence,
/// they are special and are not represented using CallExpr.
class SpecialFormExpr : public Expr {
 public:
  SpecialFormExpr(
      velox::TypePtr type,
      SpecialForm form,
      std::vector<ExprPtr> inputs);

  template <typename... T>
  SpecialFormExpr(velox::TypePtr type, SpecialForm form, T... inputs)
      : SpecialFormExpr{
            std::move(type),
            form,
            std::vector<ExprPtr>{std::forward<ExprPtr>(inputs)...}} {}

  SpecialForm form() const {
    return form_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const SpecialForm form_;
};

using SpecialFormExprPtr = std::shared_ptr<const SpecialFormExpr>;

class SortOrder {
 public:
  static const SortOrder kAscNullsFirst;
  static const SortOrder kAscNullsLast;
  static const SortOrder kDescNullsFirst;
  static const SortOrder kDescNullsLast;

  SortOrder(bool ascending, bool nullsFirst)
      : ascending_{ascending}, nullsFirst_{nullsFirst} {}

  bool isAscending() const {
    return ascending_;
  }

  bool isNullsFirst() const {
    return nullsFirst_;
  }

  bool operator==(const SortOrder& other) const = default;

  std::string toString() const {
    return fmt::format(
        "{} NULLS {}",
        (ascending_ ? "ASC" : "DESC"),
        (nullsFirst_ ? "FIRST" : "LAST"));
  }

  folly::dynamic serialize() const;

  static SortOrder deserialize(const folly::dynamic& obj);

 private:
  bool ascending_;
  bool nullsFirst_;
};

struct SortingField {
  ExprPtr expression;
  SortOrder order;

  /// Returns true if expression and sort order are equal.
  bool operator==(const SortingField& other) const;

  folly::dynamic serialize() const;

  static SortingField deserialize(const folly::dynamic& obj, void* context);
};

/// Aggregate function call. To be used in AggregateNode.
///
/// Examples:
///
///   sum(x)
///   sum(x * y)
///   sum(x) filter (where x > 10)
///   array_agg(x order by y)
///   array_agg(distinct x)
///
class AggregateExpr : public Expr {
 public:
  /// @param type Return type.
  /// @param name Name of the aggregate function.
  /// @param inputs Zero or more inputs / arguments. These may contain arbitrary
  /// trees of scalar expressions. Cannot include AggregateExpr or WindowExpr.
  /// @param filter Optional predicate. If specified, only rows that satisfy
  /// the predicate are passed to the aggregate function.
  /// @param ordering Optional sorting order. If specified, the input rows are
  /// sorted before passing to the aggregate function.
  /// @param distinct Whether to deduplicate input rows before passing to the
  /// aggregate function.
  AggregateExpr(
      velox::TypePtr type,
      std::string name,
      std::vector<ExprPtr> inputs,
      ExprPtr filter = nullptr,
      std::vector<SortingField> ordering = {},
      bool distinct = false)
      : AggregateExpr{
            ExprKind::kAggregate,
            std::move(type),
            std::move(name),
            std::move(inputs),
            std::move(filter),
            std::move(ordering),
            distinct} {}

  const std::string& name() const {
    return name_;
  }

  const ExprPtr& filter() const {
    return filter_;
  }

  const std::vector<SortingField>& ordering() const {
    return ordering_;
  }

  bool isDistinct() const {
    return distinct_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 protected:
  // Constructor for subclasses that use a distinct ExprKind.
  AggregateExpr(
      ExprKind kind,
      velox::TypePtr type,
      std::string name,
      std::vector<ExprPtr> inputs,
      ExprPtr filter = nullptr,
      std::vector<SortingField> ordering = {},
      bool distinct = false)
      : Expr{kind, std::move(type), std::move(inputs)},
        name_{std::move(name)},
        filter_{std::move(filter)},
        ordering_{std::move(ordering)},
        distinct_{distinct} {
    VELOX_USER_CHECK(!name_.empty());

    rejectLambdaCaptures();

    if (filter_ != nullptr) {
      VELOX_USER_CHECK_EQ(filter_->typeKind(), velox::TypeKind::BOOLEAN);
    }

    if (distinct_) {
      VELOX_USER_CHECK_GT(inputs_.size(), 0);

      if (!ordering_.empty()) {
        for (const auto& sortField : ordering_) {
          VELOX_USER_CHECK(
              std::any_of(
                  inputs_.begin(),
                  inputs_.end(),
                  [&](const auto& input) {
                    return *input == *sortField.expression;
                  }),
              "For DISTINCT aggregations, ORDER BY keys must appear in "
              "aggregation arguments.");
        }
      }
    }
  }

  bool equalTo(const Expr& other) const override;

 private:
  void rejectLambdaCaptures() const;

  const std::string name_;
  const ExprPtr filter_;
  const std::vector<SortingField> ordering_;
  const bool distinct_;
};

using AggregateExprPtr = std::shared_ptr<const AggregateExpr>;

/// A closed set of aggregates whose result is derivable from table metadata
/// (row counts and per-column null counts) rather than from reading the data.
/// The optimizer folds them from metadata when it is available and otherwise
/// replaces them with an ordinary aggregate. The set is a closed, hard-written
/// contract. See SpecialFormAggExpr.
///
/// These aggregates are order-insensitive, so ORDER BY is accepted and ignored
/// (as for count). The FILTER and DISTINCT modifiers are not supported, and
/// they cannot be used as window functions.
enum class SpecialAggregateKind {
  /// Number of rows in the group. Takes no inputs. Result type: BIGINT.
  kMetadataRowCount = 0,

  /// Number of null values of the input column in the group. Takes one input
  /// of any type. Result type: BIGINT.
  kMetadataNullCount = 1,

  /// Number of non-null values of the input column in the group. Takes one
  /// input of any type. Result type: BIGINT.
  kMetadataNonNullCount = 2,
};

AXIOM_DECLARE_ENUM_NAME(SpecialAggregateKind)

/// An AggregateExpr identified by a SpecialAggregateKind instead of a function
/// name. Represents an aggregate whose result is derivable from table metadata
/// rather than from reading the data (see SpecialAggregateKind). It never
/// executes in Velox: the optimizer either folds it into constants from
/// metadata or, if 'allowFallback', replaces it with a count over the data.
///
/// Subclasses AggregateExpr so it fits anywhere an aggregate does
/// (AggregateNode and expression resolution), but carries its own ExprKind
/// (kSpecialFormAgg) and a SpecialAggregateKind. Its function name is the
/// canonical name of the kind. The kind fully determines the return type
/// (always BIGINT) and input arity, so no function registry lookup is involved.
class SpecialFormAggExpr : public AggregateExpr {
 public:
  /// @param kind Which metadata aggregate this is.
  /// @param inputs Arguments, validated per kind (0 inputs for
  /// kMetadataRowCount, 1 for kMetadataNullCount / kMetadataNonNullCount).
  /// @param allowFallback Whether the optimizer may count the data when
  /// metadata cannot answer the aggregate. If false, that is an error.
  SpecialFormAggExpr(
      SpecialAggregateKind kind,
      std::vector<ExprPtr> inputs,
      bool allowFallback);

  SpecialAggregateKind kind() const {
    return kind_;
  }

  bool allowFallback() const {
    return allowFallback_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const SpecialAggregateKind kind_;
  const bool allowFallback_;
};

using SpecialFormAggExprPtr = std::shared_ptr<const SpecialFormAggExpr>;

/// Represents a window function call. Can be used in ProjectNode.
/// See https://prestodb.io/docs/current/functions/window.html for SQL-level
/// semantics.
class WindowExpr : public Expr {
 public:
  /// Selects how the frame's boundaries are interpreted relative to the
  /// current row.
  enum class WindowType {
    /// Boundaries are values of the ORDER BY column. A row R belongs to the
    /// frame of the current row C if R's ORDER BY value lies between the
    /// boundary values derived from C. Requires exactly one ORDER BY key
    /// when the frame has a PRECEDING or FOLLOWING offset.
    kRange,
    /// Boundaries are integer row counts relative to the current row.
    kRows,
    /// Boundaries count peer groups (sets of rows tied on the ORDER BY key).
    /// Not yet supported.
    kGroups,
  };
  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(WindowType)

  /// Identifies a frame endpoint relative to the current row.
  enum class BoundType {
    /// Frame extends to the first row of the partition. No bound value.
    kUnboundedPreceding,
    /// Frame endpoint is an offset before the current row. The bound value
    /// expression carries that offset (kRows) or the materialized boundary
    /// value (kRange); see Frame::startValue.
    kPreceding,
    /// Frame endpoint is the current row. No bound value.
    kCurrentRow,
    /// Frame endpoint is an offset after the current row. The bound value
    /// expression carries that offset (kRows) or the materialized boundary
    /// value (kRange); see Frame::endValue.
    kFollowing,
    /// Frame extends to the last row of the partition. No bound value.
    kUnboundedFollowing,
  };
  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(BoundType)

  /// A sliding window of rows to be processed by the function for a given
  /// input row. A frame has a WindowType (ROWS, RANGE, or GROUPS) and runs
  /// from start to end.
  ///
  /// Invariants on startValue / endValue, by (type, BoundType):
  ///   - kUnboundedPreceding, kCurrentRow, kUnboundedFollowing: value is null.
  ///   - kRows + kPreceding/kFollowing: value is an integer-typed expression
  ///     giving the row offset.
  ///   - kRange + kPreceding/kFollowing: value is an expression of the ORDER
  ///     BY column's type and evaluates to the materialized boundary value
  ///     (e.g. for `RANGE BETWEEN n PRECEDING` over `ORDER BY x`, the bound
  ///     expression evaluates to `x - n`, not to `n`). This requires the
  ///     window to have exactly one ORDER BY key. The execution engine
  ///     compares the bound expression directly against the ORDER BY column,
  ///     not against an offset.
  struct Frame {
    WindowType type;
    BoundType startType;
    ExprPtr startValue;
    BoundType endType;
    ExprPtr endValue;

    /// Returns true if frame type, bound types, and bound values are equal.
    bool operator==(const Frame& other) const;

    /// True for a k RANGE frame: a RANGE frame with an n PRECEDING or n
    /// FOLLOWING bound, which Velox computes from the current row's ORDER BY
    /// key plus or minus n. Such a frame needs its single ORDER BY key.
    bool isKRangeFrame() const {
      return type == WindowType::kRange &&
          (startValue != nullptr || endValue != nullptr);
    }

    folly::dynamic serialize() const;

    static Frame deserialize(const folly::dynamic& obj, void* context);
  };

  /// @param name Name of a window or aggregate function.
  /// @param partitionKeys Optional keys to break up the input rows into
  /// separate partitions, over which the window function is independently
  /// evaluated.
  /// @param ordering Determines the order within a partition in which input
  /// rows are processed by the window function.
  /// @param frame The window frame within the current partition that
  /// determines what to include in the window.
  WindowExpr(
      velox::TypePtr type,
      std::string name,
      std::vector<ExprPtr> inputs,
      std::vector<ExprPtr> partitionKeys,
      std::vector<SortingField> ordering,
      Frame frame,
      bool ignoreNulls);

  const std::string& name() const {
    return name_;
  }

  const std::vector<ExprPtr>& partitionKeys() const {
    return partitionKeys_;
  }

  const std::vector<SortingField>& ordering() const {
    return ordering_;
  }

  const Frame& frame() const {
    return frame_;
  }

  bool ignoreNulls() const {
    return ignoreNulls_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const std::string name_;
  const std::vector<ExprPtr> partitionKeys_;
  const std::vector<SortingField> ordering_;
  const Frame frame_;
  const bool ignoreNulls_;
};

using WindowExprPtr = std::shared_ptr<const WindowExpr>;

/// Lambda expression used an argument of a lambda function.
/// Example:
///
///   filter(array, x -> x > 10)
///
/// This expression is represented as a CallExpr("filter",...) with 2 inputs:
/// an expression that produces an array and a LambdaExpr that represents x ->
/// x > 10.
///
/// Lambda expression consists of two parts: signature and body. Signature is
/// a list of names and types of the arguments (x). Body is the expression: x
/// > 10.
///
/// Lambda body may reference columns that are not part of the signature.
/// These are called captures. Any columns visible to enclosing CallExpr are
/// also visible to LambdaExpr.
class LambdaExpr : public Expr {
 public:
  LambdaExpr(velox::RowTypePtr signature, ExprPtr body)
      : Expr{ExprKind::kLambda, std::make_shared<velox::FunctionType>(std::vector{signature->children()}, body->type()), {}},
        signature_{std::move(signature)},
        body_{std::move(body)} {
    VELOX_USER_CHECK_GT(signature_->size(), 0);
  }

  const velox::RowTypePtr& signature() const {
    return signature_;
  }

  const ExprPtr& body() const {
    return body_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const velox::RowTypePtr signature_;
  const ExprPtr body_;
};

using LambdaExprPtr = std::shared_ptr<const LambdaExpr>;

class LogicalPlanNode;
using LogicalPlanNodePtr = std::shared_ptr<const LogicalPlanNode>;

/// Scalar subquery that returns exactly one row and one column. Can be used
/// anywhere a scalar function call can be used.
class SubqueryExpr : public Expr {
 public:
  explicit SubqueryExpr(LogicalPlanNodePtr subquery);

  const LogicalPlanNodePtr& subquery() const {
    return subquery_;
  }

  void accept(const ExprVisitor& visitor, ExprVisitorContext& context)
      const override;

  folly::dynamic serialize() const override;

  static ExprPtr create(const folly::dynamic& obj, void* context);

 private:
  bool equalTo(const Expr& other) const override;

  const LogicalPlanNodePtr subquery_;
};

using SubqueryExprPtr = std::shared_ptr<const SubqueryExpr>;

} // namespace facebook::axiom::logical_plan

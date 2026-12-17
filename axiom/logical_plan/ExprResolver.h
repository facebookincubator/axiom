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

#include <optional>

#include <folly/container/F14Set.h>

#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/ExprApi.h"
#include "velox/common/base/Status.h"
#include "velox/core/ITypedExpr.h"
#include "velox/expression/FunctionSignature.h"
#include "velox/parse/Expressions.h"
#include "velox/parse/PlanNodeIdGenerator.h"
#include "velox/type/TypeCoercer.h"

namespace facebook::velox::core {
class QueryCtx;
} // namespace facebook::velox::core

namespace facebook::axiom::logical_plan {

class NameAllocator;

/// Resolves untyped expressions (velox::core::IExpr) into typed expressions
/// (Expr). Performs type inference, signature matching, implicit coercions, and
/// constant folding.
class ExprResolver {
 public:
  /// Resolves an unqualified or qualified column name to a typed input
  /// reference. Called during expression resolution to look up column types
  /// from the current plan node's input schema.
  ///
  /// @param alias Optional table alias (e.g. "t" in "t.col").
  /// @param fieldName Column name.
  using InputNameResolver = std::function<ExprPtr(
      const std::optional<std::string>& alias,
      const std::string& fieldName)>;

  /// Maps from an untyped call and resolved arguments to a resolved function
  /// call. Use only for anomalous functions where the type depends on constant
  /// arguments, e.g. Koski's make_row_from_map().
  using FunctionRewriteHook = std::function<
      ExprPtr(const std::string& name, const std::vector<ExprPtr>& args)>;

  /// Evaluates 'expr', which reads no columns and calls only deterministic
  /// functions, to a value of its type. Returns a user error status if the
  /// evaluation raises a user error, e.g. a division by zero; the resolver may
  /// replace the expression with a call to its fail function then. May also
  /// throw to reject 'expr', e.g. because it uses a function the application
  /// does not allow. The exception propagates out of planning; callers must not
  /// catch and ignore it.
  using ConstantEvaluator = std::function<velox::Expected<velox::Variant>(
      const velox::core::TypedExprPtr& expr)>;

  /// Returns a ConstantEvaluator that evaluates expressions in 'queryCtx', with
  /// memory from a child of its pool.
  static ConstantEvaluator makeConstantEvaluator(
      std::shared_ptr<velox::core::QueryCtx> queryCtx);

  /// Returns 'evaluator' with 'check' run first on a plan of each expression it
  /// evaluates: the expression projected over an empty VALUES. 'check' rejects
  /// the expression by throwing, as it rejects a plan. Lets an application that
  /// checks plans for features it does not allow check constant expressions
  /// too, before folding removes them from the plan.
  static ConstantEvaluator withPlanCheck(
      ConstantEvaluator evaluator,
      std::function<void(const LogicalPlanNode&)> check);

  /// Wraps a resolved SQL-function body so a null in any argument yields null
  /// without evaluating the body. Receives the resolved body (already coerced
  /// to the result type) and the coerced argument expressions; returns the
  /// wrapped body. The frontend supplies it so the dialect-specific null test
  /// (e.g. is_null) stays out of this layer.
  using NullWrapper = std::function<
      ExprPtr(const ExprPtr& body, const std::vector<ExprPtr>& args)>;

  /// A SQL-invoked function selected for a call, resolved into the untyped body
  /// to inline plus the metadata needed to embed it. Produced by the frontend
  /// that owns a SQL parser for the defining connector's dialect; consumed by
  /// resolveScalarTypes, which coerces and binds the call's arguments and
  /// resolves the body.
  struct ResolvedSqlFunction {
    /// Formal argument names, positionally aligned with 'argumentTypes'.
    std::vector<std::string> argumentNames;

    /// Formal argument types. The call's arguments are coerced to these before
    /// binding, so the body sees the declared types (e.g. int -> bigint).
    std::vector<velox::TypePtr> argumentTypes;

    /// Untyped scalar body expression over 'argumentNames', parsed from the
    /// connector's SQL by the frontend. Must not contain subqueries.
    velox::core::ExprPtr body;

    /// Declared result type; the resolved body is implicitly coerced to it.
    velox::TypePtr returnType;

    /// Wraps the resolved body for RETURNS NULL ON NULL INPUT, or null when the
    /// function is called on null input (no wrapping). Applied after argument
    /// binding and return-type coercion.
    NullWrapper nullWrapper;
  };

  /// Resolves a call to a SQL-invoked (inlined) function by name and argument
  /// types, or returns nullopt if 'name' is not a SQL-invoked function.
  /// Argument types select among overloads. If 'name' is a SQL-invoked function
  /// but no overload accepts 'argTypes', the resolver fails with a user error
  /// rather than returning nullopt (which would surface as a misleading
  /// function-not-found error). Installed by the frontend, which resolves the
  /// function against connectors and parses its body in the appropriate
  /// dialect.
  using SqlFunctionResolver = std::function<std::optional<ResolvedSqlFunction>(
      const std::string& name,
      const std::vector<velox::TypePtr>& argTypes)>;

  /// @param constantEvaluator Folds calls and casts of constants, or nullptr to
  /// disable constant folding. A call is folded only if its function is
  /// deterministic.
  /// @param coercer Coercion rule set used for implicit type conversions,
  /// or nullptr to disable implicit coercions.
  /// @param hook Optional rewrite hook for special functions.
  /// @param planNodeIdGenerator Plan node ID generator for subquery
  /// expressions. Required when an expression may contain a subquery;
  /// nullptr otherwise.
  /// @param nameAllocator Allocates the column names of the plans this
  /// resolver builds. Must be the allocator that named the columns of the
  /// plans its expressions read. Required when an expression may contain a
  /// subquery; nullptr otherwise.
  /// @param failFunction The dialect's function that raises an error with a
  /// VARCHAR message and returns UNKNOWN. An expression that always fails
  /// becomes a fail cast: a cast of a call to this function, with the error's
  /// message, to the expression's type. An expression fails if its evaluation
  /// fails, or if it always evaluates an input that fails. TRY of a failing
  /// input is NULL. Empty to leave failing expressions unfolded.
  /// @param standardFunctionNames The dialect's names for StandardFunctions.
  /// See PlanBuilder::Context::standardFunctionNames. Nullptr when the dialect
  /// names none.
  /// @param sqlFunctionResolver Optional resolver for SQL-invoked functions
  /// inlined from connectors. Requires a non-null 'coercer', since inlining
  /// coerces the arguments and body to their declared types.
  ExprResolver(
      ConstantEvaluator constantEvaluator,
      const velox::TypeCoercer* coercer,
      FunctionRewriteHook hook,
      std::shared_ptr<velox::core::PlanNodeIdGenerator> planNodeIdGenerator,
      std::shared_ptr<NameAllocator> nameAllocator,
      std::string failFunction,
      const StandardFunctionNames* standardFunctionNames,
      SqlFunctionResolver sqlFunctionResolver)
      : constantEvaluator_{std::move(constantEvaluator)},
        coercer_{coercer},
        hook_(std::move(hook)),
        planNodeIdGenerator_{std::move(planNodeIdGenerator)},
        nameAllocator_{std::move(nameAllocator)},
        failFunction_{std::move(failFunction)},
        standardFunctionNames_{standardFunctionNames},
        sqlFunctionResolver_{std::move(sqlFunctionResolver)} {}

  /// Returns the dialect's name for 'function'. Fails if the dialect has none.
  const std::string& standardFunctionName(StandardFunction function) const;

  /// Resolves an untyped scalar expression into a typed expression. Handles
  /// column references, function calls, casts, literals, lambdas, and
  /// subqueries. Attempts constant folding when all inputs are constants. With
  /// a fail function, an expression that always fails becomes a fail cast
  /// (see the 'failFunction' constructor parameter).
  ExprPtr resolveScalarTypes(
      const velox::core::ExprPtr& expr,
      const InputNameResolver& inputNameResolver) const;

  /// Returns 'input' cast to 'type', an implicit coercion. Folds the cast of a
  /// constant with the constant evaluator, if there is one.
  ExprPtr coerce(const ExprPtr& input, const velox::TypePtr& type) const;

  /// Returns 'predicate' if it is boolean, and otherwise 'predicate' coerced to
  /// boolean. A predicate that cannot be coerced to boolean is a user error.
  /// 'label' names the predicate in error messages.
  ExprPtr coerceToBoolean(const ExprPtr& predicate, std::string_view label)
      const;

  /// Resolves an aggregate function call. Resolves argument types, looks up
  /// the aggregate function signature, resolves the filter and ordering
  /// expressions, and produces an AggregateExpr.
  AggregateExprPtr resolveAggregateTypes(
      const velox::core::ExprPtr& expr,
      const InputNameResolver& inputNameResolver,
      const velox::core::ExprPtr& filter,
      const std::vector<SortKey>& ordering,
      bool distinct) const;

  /// Resolves an aggregate call, extracting DISTINCT / FILTER / ORDER BY from
  /// 'expr' itself (an AggregateCallExpr or SpecialFormAggCallExpr). Used for
  /// nested aggregates such as a special aggregate's fallback.
  AggregateExprPtr resolveAggregateTypes(
      const velox::core::ExprPtr& expr,
      const InputNameResolver& inputNameResolver) const;

  /// Resolves a window function call. Resolves argument types, partition keys,
  /// ordering, and frame bounds, then looks up the window function signature
  /// and produces a WindowExpr.
  WindowExprPtr resolveWindowTypes(
      const velox::core::WindowCallExpr& windowCall,
      const InputNameResolver& inputNameResolver) const;

 private:
  using ResolveFunc = velox::TypePtr (*)(
      const std::string&,
      const std::vector<velox::TypePtr>&);

  using ResolveWithCoercionsFunc = velox::TypePtr (*)(
      const std::string&,
      const std::vector<velox::TypePtr>&,
      std::vector<velox::TypePtr>&,
      const velox::TypeCoercer&);

  struct ResolvedCall {
    std::string name;
    std::vector<ExprPtr> inputs;
    velox::TypePtr type;
  };

  // The result of resolving or folding an expression. One of:
  // - 'expr' only: the resolved expression.
  // - 'expr' and 'failure': 'expr' always fails with the message 'failure'.
  //   'expr' is left unfolded, without a fail cast.
  // - 'failure' only: folding the expression failed with this message.
  // - Neither: the expression does not fold, or the rule does not apply.
  struct Resolution {
    ExprPtr expr;
    std::optional<std::string> failure;
  };

  // The failures of a call's inputs, by input index. Empty if no input fails.
  using InputFailures = std::vector<std::optional<std::string>>;

  // Resolves 'expr', reporting a failure in Resolution::failure instead of
  // building a fail cast.
  Resolution resolveWithFailure(
      const velox::core::ExprPtr& expr,
      const InputNameResolver& inputNameResolver) const;

  // Returns the resolution of 'node', given the failure of evaluating 'node'
  // itself and the failures of its inputs. A fail cast among the inputs counts
  // as a failing input.
  // - 'node' fails with 'failure' if set, or else with the failure of the
  //   first failing input whose failure fails 'node': any input of a call, or
  //   a leading input of a special form, such as IF's condition.
  // - TRY of a failing input is a NULL constant.
  // - Any other failing input becomes a fail cast, so 'node' is rebuilt with
  //   that input replaced.
  Resolution propagateFailures(
      ExprPtr node,
      std::optional<std::string> failure,
      const InputFailures& inputFailures) const;

  // Returns 'inputs' with each input that fails replaced by a fail cast, for
  // code that reads the inputs without their failures.
  std::vector<ExprPtr> withFailCasts(
      const std::vector<ExprPtr>& inputs,
      const InputFailures& inputFailures) const;

  // Returns a fail cast to 'type' raising 'message'.
  ExprPtr makeFailCast(const velox::TypePtr& type, std::string message) const;

  // Resolves a list of untyped scalar arguments to typed expressions.
  std::vector<ExprPtr> resolveScalarInputs(
      const std::vector<velox::core::ExprPtr>& inputs,
      const InputNameResolver& inputNameResolver) const;

  // Resolves a SpecialFormAggCallExpr into a SpecialFormAggExpr. These
  // aggregates reject the DISTINCT and FILTER modifiers ('filter' / 'distinct'
  // here) and ignore ORDER BY (order-insensitive).
  AggregateExprPtr resolveSpecialFormAgg(
      const velox::core::SpecialFormAggCallExpr& expr,
      const InputNameResolver& inputNameResolver,
      const velox::core::ExprPtr& filter,
      bool distinct) const;

  // Resolves function call arguments (including lambdas) and determines the
  // return type using the provided resolve functions. Used by both
  // resolveAggregateTypes and resolveWindowTypes.
  ResolvedCall resolveCallTypes(
      const velox::core::ExprPtr& expr,
      const InputNameResolver& inputNameResolver,
      const char* label,
      ResolveFunc resolveFunc,
      ResolveWithCoercionsFunc resolveWithCoercionsFunc) const;

  ExprPtr resolveLambdaExpr(
      const velox::core::LambdaExpr& lambdaExpr,
      const std::vector<velox::TypePtr>& lambdaInputTypes,
      const InputNameResolver& inputNameResolver) const;

  // Returns no expression if 'callExpr' has no lambda inputs.
  Resolution tryResolveCallWithLambdas(
      const std::shared_ptr<const velox::core::CallExpr>& callExpr,
      const InputNameResolver& inputNameResolver) const;

  // Resolves 'name'(inputs) as a SQL-invoked function inlined from a connector,
  // or returns nullptr if 'name' is not such a function. Binds the argument
  // names to 'inputs', resolves the body, and coerces it to the declared return
  // type.
  ExprPtr resolveSqlFunction(
      const std::string& name,
      const std::vector<ExprPtr>& inputs,
      const InputFailures& inputFailures) const;

  // Resolves lambda arguments in order, using the already resolved non-lambda
  // arguments and the lambdas before each one. Populates 'resolvedInputs'
  // entries that correspond to lambda arguments.
  //
  // @param inputs Function arguments.
  // @param signature Function signature.
  // @param resolvedInputs Partially resolved function arguments. 1:1 with
  // 'inputs'. Non-lambda arguments are resolved and therefore not null. Lambda
  // entries are ignored and overwritten.
  // @return True if all arguments were resolved successfully and
  // 'resolvedInputs' was updated. False otherwise.
  bool resolveLambdaArguments(
      const std::vector<velox::core::ExprPtr>& inputs,
      const velox::exec::FunctionSignature& signature,
      std::vector<ExprPtr>& resolvedInputs,
      const InputNameResolver& inputNameResolver) const;

  // The tryFold* functions return a constant, or only the failure if
  // evaluation fails, or neither if the expression does not fold.
  Resolution tryFoldCall(
      const velox::TypePtr& type,
      const std::string& name,
      const std::vector<ExprPtr>& inputs) const;

  Resolution tryFoldCast(
      const velox::TypePtr& type,
      const ExprPtr& input,
      bool isTryCast) const;

  // Returns 'expr' folded to a constant, or only the failure if its evaluation
  // fails. Returns neither if it fails and failFunction_ is empty.
  Resolution tryFold(const velox::core::TypedExprPtr& expr) const;

  Resolution tryFoldSpecialForm(
      const std::string& name,
      const std::vector<ExprPtr>& inputs) const;

  // Resolves 'expr' when it is an IN whose list holds two or more literals.
  // The function rewrite hook sees it first, as for any call. When every
  // literal converts to the common type unchanged (see
  // ConstantExpr::tryConvert), builds IN_ARRAY with one ARRAY constant and no
  // expression per literal. Otherwise builds IN with one input per literal.
  // Returns no expression for any other expression.
  Resolution tryResolveConstantIn(
      const velox::core::IExpr& expr,
      const InputNameResolver& inputNameResolver) const;

  // Returns the dialect's name for 'function', or nullptr if it has none.
  const std::string* findStandardFunctionName(StandardFunction function) const;

  // Returns a call of the dialect's function that 'call' stands for. AND and
  // OR are special forms, named the same in every dialect.
  velox::core::ExprPtr toDialectCall(
      const velox::core::StandardCallExpr& call) const;

  ConstantEvaluator constantEvaluator_;
  // Nullable: nullptr means implicit coercions are disabled.
  const velox::TypeCoercer* coercer_;
  FunctionRewriteHook hook_;
  std::shared_ptr<velox::core::PlanNodeIdGenerator> planNodeIdGenerator_;
  std::shared_ptr<NameAllocator> nameAllocator_;
  std::string failFunction_;
  // Nullable. Not owned.
  const StandardFunctionNames* standardFunctionNames_;
  SqlFunctionResolver sqlFunctionResolver_;

  // Names of SQL-invoked functions currently being inlined on the active
  // resolveScalarTypes recursion, used to reject recursive definitions. This
  // guard only catches recursion routed back through this same ExprResolver: it
  // relies on sqlFunctionResolver_ returning an unresolved body that this
  // instance resolves (nested SQL functions must not be resolved by a different
  // ExprResolver). Resolution through a single ExprResolver is single-threaded.
  mutable folly::F14FastSet<std::string> inliningFunctions_;
};
} // namespace facebook::axiom::logical_plan

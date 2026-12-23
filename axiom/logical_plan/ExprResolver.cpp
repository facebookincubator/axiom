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
#include "axiom/logical_plan/ExprResolver.h"

#include <span>

#include <folly/ScopeGuard.h>
#include <folly/container/F14Map.h>

#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/logical_plan/NameAllocator.h"
#include "velox/core/Expressions.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregateFunctionRegistry.h"
#include "velox/exec/WindowFunction.h"
#include "velox/expression/Expr.h"
#include "velox/expression/ExprConstants.h"
#include "velox/expression/FunctionSignature.h"
#include "velox/expression/SignatureBinder.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/FunctionRegistry.h"
#include "velox/parse/Expressions.h"

namespace facebook::axiom::logical_plan {

namespace {

ExprPtr makeConstantExpr(velox::TypePtr type, velox::Variant value) {
  return std::make_shared<ConstantExpr>(
      std::move(type), std::make_shared<velox::Variant>(std::move(value)));
}

std::string toString(
    const std::string& functionName,
    const std::vector<velox::TypePtr>& argTypes) {
  std::ostringstream signature;
  signature << functionName << "(";
  for (auto i = 0; i < argTypes.size(); i++) {
    if (i > 0) {
      signature << ", ";
    }
    signature << argTypes[i]->toString();
  }
  signature << ")";
  return signature.str();
}

std::string toString(
    const std::vector<const velox::exec::FunctionSignature*>& signatures) {
  std::stringstream out;
  for (auto i = 0; i < signatures.size(); ++i) {
    if (i > 0) {
      out << ", ";
    }
    out << signatures[i]->toString();
  }
  return out.str();
}

void applyCoercions(
    std::vector<ExprPtr>& inputs,
    const std::vector<velox::TypePtr>& coercions,
    const ExprResolver& resolver) {
  if (coercions.empty()) {
    return;
  }

  for (auto i = 0; i < inputs.size(); ++i) {
    if (const auto& coercion = coercions.at(i)) {
      inputs[i] = resolver.coerce(inputs[i], coercion);
    }
  }
}

// Resolves 'name' against the remote inference functions: LLM completion,
// embedding, model prediction.
velox::TypePtr tryResolveInferenceFunction(
    const std::string& name,
    const std::vector<velox::TypePtr>& argTypes,
    std::vector<velox::TypePtr>& coercions,
    const velox::TypeCoercer* coercer) {
  const auto entry = velox::exec::rpc::AsyncRPCFunctionRegistry::find(name);
  if (!entry.has_value()) {
    return nullptr;
  }

  if (coercer != nullptr) {
    // The failed scalar attempt may have left entries, and
    // tryResolveReturnTypeWithCoercions() appends rather than assigns.
    coercions.clear();
    if (auto type = velox::exec::tryResolveReturnTypeWithCoercions(
            entry->signatures, argTypes, coercions, *coercer)) {
      return type;
    }
  } else {
    for (const auto& signature : entry->signatures) {
      velox::exec::SignatureBinder binder{
          *signature, argTypes, velox::TypeCoercer::defaults()};
      if (binder.tryBind()) {
        if (auto type = binder.tryResolveReturnType()) {
          return type;
        }
      }
    }
  }

  return nullptr;
}

[[noreturn]] void throwCannotResolveScalarFunction(
    const std::string& name,
    const std::vector<velox::TypePtr>& argTypes) {
  auto allSignatures = velox::getFunctionSignatures();
  auto it = allSignatures.find(name);
  if (it != allSignatures.end()) {
    const auto& functionSignatures = it->second;
    VELOX_USER_FAIL(
        "Scalar function signature is not supported: {}. Supported signatures: {}.",
        toString(name, argTypes),
        toString(functionSignatures));
  }

  if (const auto entry =
          velox::exec::rpc::AsyncRPCFunctionRegistry::find(name)) {
    VELOX_USER_FAIL(
        "Inference function signature is not supported: {}. "
        "Supported signatures: {}.",
        toString(name, argTypes),
        velox::exec::toString(entry->signatures));
  }

  VELOX_USER_FAIL("Scalar function doesn't exist: {}.", name);
}

velox::TypePtr resolveScalarFunction(
    const std::string& name,
    const std::vector<velox::TypePtr>& argTypes,
    std::vector<velox::TypePtr>& coercions,
    const velox::TypeCoercer* coercer) {
  if (coercer != nullptr) {
    if (auto type = velox::resolveFunctionOrCallableSpecialFormWithCoercions(
            name, argTypes, coercions, *coercer)) {
      return type;
    }
  } else {
    if (auto type =
            velox::resolveFunctionOrCallableSpecialForm(name, argTypes)) {
      return type;
    }
  }

  if (auto type =
          tryResolveInferenceFunction(name, argTypes, coercions, coercer)) {
    return type;
  }

  throwCannotResolveScalarFunction(name, argTypes);
}

std::vector<velox::TypePtr> toTypes(const std::vector<ExprPtr>& exprs) {
  std::vector<velox::TypePtr> types;
  types.reserve(exprs.size());
  for (auto& expr : exprs) {
    types.push_back(expr->type());
  }

  return types;
}

// Resolves a scalar function with the given name and arguments. Applies
// coercions if 'coercer' is non-null.
//
// If 'name' is a lambda function and 'coercer' is non-null, the lambda may
// need to be resolved again after applying coercions to non-lambda arguments.
// If that's the case, this function applies coercion to non-lambda arguments
// and returns nullptr. The caller is expected to resolve lambda arguments again
// using modified non-lambda arguments.
velox::TypePtr resolveScalarFunction(
    const std::string& name,
    std::vector<ExprPtr>& args,
    const velox::TypeCoercer* coercer,
    const ExprResolver& resolver) {
  const auto argTypes = toTypes(args);

  std::vector<velox::TypePtr> coercions;
  auto returnType = resolveScalarFunction(name, argTypes, coercions, coercer);

  bool hasFunctionCoercion = false;
  bool hasNonFunctionCoercion = false;
  if (!coercions.empty()) {
    for (auto i = 0; i < args.size(); ++i) {
      if (coercions[i] != nullptr) {
        if (args[i]->type()->isFunction()) {
          hasFunctionCoercion = true;
          coercions[i] = nullptr;
        } else {
          hasNonFunctionCoercion = true;
        }
      }
    }
  }

  if (hasFunctionCoercion && !hasNonFunctionCoercion) {
    throwCannotResolveScalarFunction(name, argTypes);
  }

  applyCoercions(args, coercions, resolver);

  if (hasFunctionCoercion) {
    return nullptr;
  }

  return returnType;
}

ExprPtr resolveSpecialFormWithCoercions(
    SpecialForm form,
    const std::string& name,
    std::vector<ExprPtr>& inputs,
    const velox::TypeCoercer& coercer,
    const ExprResolver& resolver) {
  std::vector<velox::TypePtr> coercions;
  auto returnType = resolveCallableSpecialFormWithCoercions(
      name, toTypes(inputs), coercions, coercer);
  VELOX_CHECK_NOT_NULL(returnType);

  applyCoercions(inputs, coercions, resolver);
  return std::make_shared<SpecialFormExpr>(returnType, form, inputs);
}

// Returns a subquery that casts the column of 'input' to 'type'. The cast goes
// inside the subquery because IN reads a subquery as a set of values.
ExprPtr coerceSubquery(
    const SubqueryExpr& input,
    const velox::TypePtr& type,
    velox::core::PlanNodeIdGenerator& planNodeIdGenerator,
    NameAllocator& nameAllocator) {
  const auto& subquery = input.subquery();
  VELOX_CHECK_EQ(subquery->outputType()->size(), 1);
  const auto& name = subquery->outputType()->nameOf(0);
  return std::make_shared<SubqueryExpr>(std::make_shared<ProjectNode>(
      planNodeIdGenerator.next(),
      subquery,
      std::vector<std::string>{nameAllocator.newName(name)},
      std::vector<ExprPtr>{std::make_shared<SpecialFormExpr>(
          type,
          SpecialForm::kCast,
          std::make_shared<InputReferenceExpr>(
              subquery->outputType()->childAt(0), name))}));
}

namespace {

int64_t toIntegerValue(const ConstantExpr& expr) {
  switch (expr.type()->kind()) {
    case velox::TypeKind::BIGINT:
      return expr.value()->value<int64_t>();
    case velox::TypeKind::INTEGER:
      return expr.value()->value<int32_t>();
    case velox::TypeKind::SMALLINT:
      return expr.value()->value<int16_t>();
    case velox::TypeKind::TINYINT:
      return expr.value()->value<int8_t>();
    default:
      VELOX_USER_FAIL(
          "ROW subscript index must be an integer constant: {}",
          expr.toString());
  }
}

// Returns the values of 'literals' as one ARRAY of 'type' when each converts to
// 'type' unchanged; see ConstantExpr::tryConvert. Returns std::nullopt
// otherwise.
std::optional<velox::Variant> tryMakeLiteralArray(
    const std::vector<const velox::core::ConstantExpr*>& literals,
    const velox::TypePtr& type) {
  std::vector<velox::Variant> elements;
  elements.reserve(literals.size());
  for (const auto* literal : literals) {
    auto element =
        ConstantExpr::tryConvert(literal->value(), literal->type(), type);
    if (!element.has_value()) {
      return std::nullopt;
    }
    elements.push_back(std::move(*element));
  }
  return velox::Variant::array(std::move(elements));
}

// Resolves 'row[index]' on a ROW value, with a constant 1-based index, as
// DEREFERENCE with a 0-based index.
ExprPtr resolveDereference(const std::vector<ExprPtr>& resolvedInputs) {
  VELOX_USER_CHECK_EQ(2, resolvedInputs.size());

  const auto& rowType = resolvedInputs.at(0)->type()->asRow();

  const auto& fieldExpr = resolvedInputs.at(1);
  VELOX_USER_CHECK(
      fieldExpr->isConstant(),
      "ROW subscript index must be an integer constant: {}",
      fieldExpr->toString());

  const auto index = toIntegerValue(*fieldExpr->as<ConstantExpr>());
  VELOX_USER_CHECK_GE(index, 1, "Subscript index must be 1-based");
  VELOX_USER_CHECK_LE(index, rowType.size(), "Subscript index out of range");

  const auto zeroBasedIndex = static_cast<int32_t>(index - 1);

  std::vector<ExprPtr> newInputs = {
      resolvedInputs.at(0), makeConstantExpr(velox::INTEGER(), zeroBasedIndex)};

  return std::make_shared<SpecialFormExpr>(
      rowType.childAt(zeroBasedIndex), SpecialForm::kDereference, newInputs);
}

// Resolves IN, coercing the checked value and the values in the list to their
// least common super type.
ExprPtr resolveIn(
    std::vector<ExprPtr>& resolvedInputs,
    const velox::TypeCoercer* coercer,
    const ExprResolver& resolver) {
  if (coercer != nullptr) {
    VELOX_USER_CHECK_GE(
        resolvedInputs.size(), 2, "IN must have at least two inputs");

    // The left operand and every value in the list share one type: the
    // least common super type of all of them.
    velox::TypePtr type = resolvedInputs.at(0)->type();
    for (auto i = 1; i < resolvedInputs.size(); ++i) {
      const auto& newType = resolvedInputs.at(i)->type();
      velox::TypePtr commonType = coercer->leastCommonSuperType(type, newType);
      VELOX_USER_CHECK_NOT_NULL(
          commonType,
          "All inputs to IN must be coercible to a single type: {} vs. {}",
          type->toString(),
          newType->toString());
      type = std::move(commonType);
    }

    for (auto& input : resolvedInputs) {
      if (!input->type()->equivalent(*type)) {
        input = resolver.coerce(input, type);
      }
    }
  }

  return std::make_shared<SpecialFormExpr>(
      velox::BOOLEAN(), SpecialForm::kIn, resolvedInputs);
}

// Resolves NULLIF, appending a NULL of the arguments' common type.
ExprPtr resolveNullIf(
    std::vector<ExprPtr>& resolvedInputs,
    const velox::TypeCoercer* coercer) {
  VELOX_USER_CHECK_EQ(
      resolvedInputs.size(), 2, "NULLIF requires exactly 2 arguments");

  const auto& valueType = resolvedInputs[0]->type();
  const auto& comparandType = resolvedInputs[1]->type();

  velox::TypePtr commonType;
  if (valueType->equivalent(*comparandType)) {
    commonType = valueType;
  } else {
    VELOX_USER_CHECK_NOT_NULL(
        coercer,
        "NULLIF arguments have different types and implicit coercions are disabled: {} vs {}",
        valueType->toString(),
        comparandType->toString());
    commonType = coercer->leastCommonSuperType(valueType, comparandType);
    VELOX_USER_CHECK_NOT_NULL(
        commonType,
        "Cannot find common type for NULLIF arguments: {} vs {}",
        valueType->toString(),
        comparandType->toString());
  }

  // Append a null literal of the common type to carry the type information.
  resolvedInputs.push_back(makeConstantExpr(commonType, commonType->kind()));

  return std::make_shared<SpecialFormExpr>(
      valueType, SpecialForm::kNullIf, resolvedInputs);
}

} // namespace

ExprPtr tryResolveSpecialForm(
    const std::string& name,
    std::vector<ExprPtr>& resolvedInputs,
    const velox::TypeCoercer* coercer,
    const ExprResolver& resolver) {
  if (name == velox::expression::kAnd || name == velox::expression::kOr) {
    const bool isAnd = (name == velox::expression::kAnd);
    const auto form = isAnd ? SpecialForm::kAnd : SpecialForm::kOr;

    if (coercer != nullptr) {
      return resolveSpecialFormWithCoercions(
          form,
          isAnd ? velox::expression::kAnd : velox::expression::kOr,
          resolvedInputs,
          *coercer,
          resolver);
    }

    return std::make_shared<SpecialFormExpr>(
        velox::BOOLEAN(), form, resolvedInputs);
  }

  if (name == velox::expression::kRowConstructor) {
    std::vector<std::string> names(resolvedInputs.size());
    return std::make_shared<SpecialFormExpr>(
        velox::ROW(std::move(names), toTypes(resolvedInputs)),
        SpecialForm::kRowConstructor,
        resolvedInputs);
  }

  if (name == velox::expression::kTry) {
    return std::make_shared<SpecialFormExpr>(
        resolvedInputs.at(0)->type(), SpecialForm::kTry, resolvedInputs);
  }

  if (name == velox::expression::kCoalesce) {
    if (coercer != nullptr) {
      return resolveSpecialFormWithCoercions(
          SpecialForm::kCoalesce,
          velox::expression::kCoalesce,
          resolvedInputs,
          *coercer,
          resolver);
    }

    return std::make_shared<SpecialFormExpr>(
        resolvedInputs.at(0)->type(), SpecialForm::kCoalesce, resolvedInputs);
  }

  if (name == velox::expression::kIf) {
    if (resolvedInputs.size() == 2) {
      // Add null ELSE clause.
      const auto& type = resolvedInputs.back()->type();
      resolvedInputs.emplace_back(makeConstantExpr(type, type->kind()));
    }

    if (coercer != nullptr) {
      return resolveSpecialFormWithCoercions(
          SpecialForm::kIf,
          velox::expression::kIf,
          resolvedInputs,
          *coercer,
          resolver);
    }

    return std::make_shared<SpecialFormExpr>(
        resolvedInputs.at(1)->type(), SpecialForm::kIf, resolvedInputs);
  }

  if (name == velox::expression::kSwitch) {
    if (coercer != nullptr) {
      return resolveSpecialFormWithCoercions(
          SpecialForm::kSwitch,
          velox::expression::kSwitch,
          resolvedInputs,
          *coercer,
          resolver);
    }
    return std::make_shared<SpecialFormExpr>(
        resolvedInputs.at(1)->type(), SpecialForm::kSwitch, resolvedInputs);
  }

  if (name == velox::expression::kCase) {
    if (coercer != nullptr) {
      return resolveSpecialFormWithCoercions(
          SpecialForm::kCase,
          velox::expression::kCase,
          resolvedInputs,
          *coercer,
          resolver);
    }
    return std::make_shared<SpecialFormExpr>(
        resolvedInputs.at(2)->type(), SpecialForm::kCase, resolvedInputs);
  }

  if (name == "subscript" && resolvedInputs.at(0)->type()->isRow()) {
    return resolveDereference(resolvedInputs);
  }

  if (name == velox::expression::kIn) {
    return resolveIn(resolvedInputs, coercer, resolver);
  }

  if (name == "exists") {
    return std::make_shared<SpecialFormExpr>(
        velox::BOOLEAN(), SpecialForm::kExists, resolvedInputs);
  }

  if (name == velox::expression::kNullIf) {
    return resolveNullIf(resolvedInputs, coercer);
  }

  return nullptr;
}
} // namespace

ExprPtr ExprResolver::resolveLambdaExpr(
    const velox::core::LambdaExpr& lambdaExpr,
    const std::vector<velox::TypePtr>& lambdaInputTypes,
    const InputNameResolver& inputNameResolver) const {
  const auto& names = lambdaExpr.arguments();
  const auto& body = lambdaExpr.body();

  VELOX_CHECK_LE(names.size(), lambdaInputTypes.size());
  std::vector<velox::TypePtr> types;
  types.reserve(names.size());
  for (auto i = 0; i < names.size(); ++i) {
    types.push_back(lambdaInputTypes[i]);
  }

  auto signature =
      ROW(std::vector<std::string>(names), std::vector<velox::TypePtr>(types));
  auto lambdaResolver = [inputNameResolver, signature](
                            const std::optional<std::string>& alias,
                            const std::string& fieldName) -> ExprPtr {
    if (!alias.has_value()) {
      auto maybeIdx = signature->getChildIdxIfExists(fieldName);
      if (maybeIdx.has_value()) {
        return std::make_shared<InputReferenceExpr>(
            signature->childAt(maybeIdx.value()), fieldName);
      }
    }
    return inputNameResolver(alias, fieldName);
  };

  return std::make_shared<LambdaExpr>(
      signature, resolveScalarTypes(body, lambdaResolver));
}

namespace {
bool isLambdaArgument(const velox::exec::TypeSignature& typeSignature) {
  return typeSignature.baseName() == "function";
}

bool hasLambdaArgument(const velox::exec::FunctionSignature& signature) {
  return std::ranges::any_of(signature.argumentTypes(), isLambdaArgument);
}

bool isLambdaArgument(
    const velox::exec::TypeSignature& typeSignature,
    size_t numInputs) {
  return isLambdaArgument(typeSignature) &&
      typeSignature.parameters().size() == numInputs + 1;
}

bool isLambdaSignature(
    const velox::exec::FunctionSignature* signature,
    const std::shared_ptr<const velox::core::CallExpr>& callExpr) {
  if (!hasLambdaArgument(*signature)) {
    return false;
  }

  const auto numArguments = callExpr->inputs().size();

  if (numArguments != signature->argumentTypes().size()) {
    return false;
  }

  bool match = true;
  for (size_t i = 0; i < numArguments; ++i) {
    if (const auto* lambda =
            callExpr->inputAt(i)->as<velox::core::LambdaExpr>()) {
      const auto numLambdaInputs = lambda->arguments().size();
      const auto& argumentType = signature->argumentTypes()[i];
      if (!isLambdaArgument(argumentType, numLambdaInputs)) {
        match = false;
        break;
      }
    }
  }

  return match;
}

const velox::exec::FunctionSignature* FOLLY_NULLABLE findLambdaSignature(
    const std::vector<std::shared_ptr<velox::exec::AggregateFunctionSignature>>&
        signatures,
    const std::shared_ptr<const velox::core::CallExpr>& callExpr) {
  const velox::exec::FunctionSignature* matchingSignature = nullptr;
  for (const auto& signature : signatures) {
    if (isLambdaSignature(signature.get(), callExpr)) {
      VELOX_CHECK_NULL(
          matchingSignature,
          "Cannot resolve ambiguous lambda function signatures for {}.",
          callExpr->name());
      matchingSignature = signature.get();
    }
  }

  return matchingSignature;
}

const velox::exec::FunctionSignature* FOLLY_NULLABLE findLambdaSignature(
    const std::vector<const velox::exec::FunctionSignature*>& signatures,
    const std::shared_ptr<const velox::core::CallExpr>& callExpr) {
  const velox::exec::FunctionSignature* matchingSignature = nullptr;
  for (const auto& signature : signatures) {
    if (isLambdaSignature(signature, callExpr)) {
      VELOX_CHECK_NULL(
          matchingSignature,
          "Cannot resolve ambiguous lambda function signatures for {}.",
          callExpr->name());
      matchingSignature = signature;
    }
  }

  return matchingSignature;
}

const velox::exec::FunctionSignature* findLambdaSignature(
    const std::shared_ptr<const velox::core::CallExpr>& callExpr) {
  const auto name = velox::exec::sanitizeName(callExpr->name());

  // Look for a scalar lambda function.
  auto scalarSignatures = velox::getFunctionSignatures(name);
  if (!scalarSignatures.empty()) {
    return findLambdaSignature(scalarSignatures, callExpr);
  }

  // Look for an aggregate lambda function.
  if (auto signatures = velox::exec::getAggregateFunctionSignatures(name)) {
    return findLambdaSignature(signatures.value(), callExpr);
  }

  return nullptr;
}
} // namespace

bool ExprResolver::resolveLambdaArguments(
    const std::vector<velox::core::ExprPtr>& inputs,
    const velox::exec::FunctionSignature& signature,
    std::vector<ExprPtr>& resolvedInputs,
    const InputNameResolver& inputNameResolver) const {
  const auto numArgs = resolvedInputs.size();
  VELOX_CHECK_EQ(numArgs, inputs.size());

  std::vector<velox::TypePtr> argTypes(numArgs);
  for (auto i = 0; i < numArgs; ++i) {
    if (!isLambdaArgument(signature.argumentTypes()[i])) {
      argTypes[i] = resolvedInputs[i]->type();
    }
  }

  for (auto i = 0; i < numArgs; ++i) {
    const auto& argSignature = signature.argumentTypes()[i];
    if (!isLambdaArgument(argSignature)) {
      continue;
    }

    // A lambda's return type can widen a type variable that a later lambda
    // takes as a parameter, e.g. reduce's state when the initial state is
    // NULL. Bind with coercions so an UNKNOWN argument resolves the lambda's
    // type variables.
    velox::exec::SignatureBinder binder(
        signature, argTypes, velox::TypeCoercer::defaults());
    std::vector<velox::Coercion> coercions;
    binder.tryBindWithCoercions(coercions);

    std::vector<velox::TypePtr> lambdaTypes;
    for (auto j = 0; j < argSignature.parameters().size() - 1; ++j) {
      auto type = binder.tryResolveType(argSignature.parameters()[j]);
      if (type == nullptr) {
        return false;
      }
      lambdaTypes.push_back(type);
    }

    resolvedInputs[i] = resolveLambdaExpr(
        *inputs[i]->as<velox::core::LambdaExpr>(),
        lambdaTypes,
        inputNameResolver);
    argTypes[i] = resolvedInputs[i]->type();
  }

  return true;
}

ExprResolver::Resolution ExprResolver::tryResolveCallWithLambdas(
    const std::shared_ptr<const velox::core::CallExpr>& callExpr,
    const InputNameResolver& inputNameResolver) const {
  if (callExpr == nullptr) {
    return {};
  }

  if (!std::ranges::any_of(callExpr->inputs(), [](const auto& input) {
        return input->is(velox::core::IExpr::Kind::kLambda);
      })) {
    // Not lambda inputs.
    return {};
  }

  auto signature = findLambdaSignature(callExpr);
  VELOX_CHECK_NOT_NULL(
      signature, "Cannot resolve lambda function: {}", callExpr->toString());

  // Resolve non-lambda arguments first.
  const auto numArgs = callExpr->inputs().size();
  std::vector<ExprPtr> children(numArgs);
  InputFailures failures;
  for (auto i = 0; i < numArgs; ++i) {
    if (!isLambdaArgument(signature->argumentTypes()[i])) {
      auto child = resolveWithFailure(callExpr->inputAt(i), inputNameResolver);
      if (child.failure.has_value()) {
        failures.resize(numArgs);
        failures[i] = std::move(child.failure);
      }
      children[i] = std::move(child.expr);
    }
  }

  // Resolve lambda arguments.
  if (!resolveLambdaArguments(
          callExpr->inputs(), *signature, children, inputNameResolver)) {
    return {};
  }

  const auto name = velox::exec::sanitizeName(callExpr->name());

  auto returnType = resolveScalarFunction(name, children, coercer_, *this);
  if (returnType == nullptr) {
    VELOX_CHECK_NOT_NULL(coercer_);
    if (!resolveLambdaArguments(
            callExpr->inputs(), *signature, children, inputNameResolver)) {
      return {};
    }

    returnType =
        resolveScalarFunction(name, children, /*coercer=*/nullptr, *this);
    VELOX_CHECK_NOT_NULL(returnType);
  }

  return propagateFailures(
      std::make_shared<CallExpr>(returnType, name, std::move(children)),
      std::nullopt,
      failures);
}

// static
ExprResolver::ConstantEvaluator ExprResolver::makeConstantEvaluator(
    std::shared_ptr<velox::core::QueryCtx> queryCtx) {
  VELOX_CHECK_NOT_NULL(queryCtx);
  std::shared_ptr<velox::memory::MemoryPool> pool =
      queryCtx->pool()->addLeafChild("constantEvaluation");
  return [queryCtx = std::move(queryCtx),
          pool = std::move(pool)](const velox::core::TypedExprPtr& expr)
             -> velox::Expected<velox::Variant> {
    velox::VectorPtr vector;
    try {
      vector = velox::exec::tryEvaluateConstantExpression(
          expr, pool.get(), queryCtx, /*suppressEvaluationFailures=*/false);
    } catch (const velox::VeloxUserError& e) {
      return folly::makeUnexpected(velox::Status::UserError("{}", e.message()));
    }
    VELOX_CHECK_NOT_NULL(
        vector,
        "Constant evaluation must receive a constant, deterministic expression: {}",
        expr->toString());
    return vector->variantAt(0);
  };
}

namespace {
// Returns 'expr', a constant expression the resolver folds, as a logical
// expression: a call or a cast whose inputs are calls, casts or constants.
ExprPtr toLogicalExpr(const velox::core::TypedExprPtr& expr) {
  std::vector<ExprPtr> inputs;
  inputs.reserve(expr->inputs().size());
  for (const auto& input : expr->inputs()) {
    inputs.push_back(toLogicalExpr(input));
  }
  if (expr->isConstantKind()) {
    const auto* constant = expr->asUnchecked<velox::core::ConstantTypedExpr>();
    VELOX_CHECK(
        !constant->hasValueVector(),
        "Constant to fold must hold a value: {}",
        expr->toString());
    return makeConstantExpr(expr->type(), constant->value());
  }
  if (expr->isCastKind()) {
    return std::make_shared<SpecialFormExpr>(
        expr->type(),
        expr->asUnchecked<velox::core::CastTypedExpr>()->isTryCast()
            ? SpecialForm::kTryCast
            : SpecialForm::kCast,
        std::move(inputs));
  }
  VELOX_CHECK(
      expr->isCallKind(),
      "Expression to fold must be a call, a cast or a constant: {}",
      expr->toString());
  return std::make_shared<CallExpr>(
      expr->type(),
      expr->asUnchecked<velox::core::CallTypedExpr>()->name(),
      std::move(inputs));
}
} // namespace

ExprResolver::ConstantEvaluator ExprResolver::withPlanCheck(
    ConstantEvaluator evaluator,
    std::function<void(const LogicalPlanNode&)> check) {
  VELOX_CHECK_NOT_NULL(evaluator);
  VELOX_CHECK_NOT_NULL(check);
  return [evaluator = std::move(evaluator),
          check = std::move(check)](const velox::core::TypedExprPtr& expr) {
    const ProjectNode plan(
        "0",
        std::make_shared<ValuesNode>(
            "1", velox::ROW({}), ValuesNode::Variants{}),
        {"expr"},
        {toLogicalExpr(expr)});
    check(plan);
    return evaluator(expr);
  };
}

namespace {
velox::core::TypedExprPtr toTypedConstant(const ExprPtr& expr) {
  return std::make_shared<velox::core::ConstantTypedExpr>(
      expr->type(), *expr->as<ConstantExpr>()->value());
}
} // namespace

ExprResolver::Resolution ExprResolver::tryFold(
    const velox::core::TypedExprPtr& expr) const {
  velox::Expected<velox::Variant> value = constantEvaluator_(expr);
  if (value.hasError()) {
    if (failFunction_.empty()) {
      return {};
    }
    return {.failure = value.error().message()};
  }
  return {.expr = makeConstantExpr(expr->type(), std::move(value).value())};
}

ExprResolver::Resolution ExprResolver::tryFoldCall(
    const velox::TypePtr& type,
    const std::string& name,
    const std::vector<ExprPtr>& inputs) const {
  if (!constantEvaluator_) {
    return {};
  }
  for (const auto& arg : inputs) {
    if (!arg->isConstant()) {
      return {};
    }
  }
  if (!velox::isDeterministic(name).value_or(false)) {
    return {};
  }
  std::vector<velox::core::TypedExprPtr> args;
  args.reserve(inputs.size());
  for (const auto& arg : inputs) {
    args.push_back(toTypedConstant(arg));
  }
  return tryFold(
      std::make_shared<velox::core::CallTypedExpr>(
          type, std::move(args), name));
}

ExprResolver::Resolution ExprResolver::tryFoldSpecialForm(
    const std::string& name,
    const std::vector<ExprPtr>& inputs) const {
  if (!constantEvaluator_) {
    return {};
  }
  if (name == "in" && inputs.at(0)->isConstant() &&
      !inputs.at(1)->isSubquery()) {
    auto elementType = inputs[0]->type();

    std::vector<velox::Variant> arrayElements;
    arrayElements.reserve(inputs.size() - 1);
    for (size_t i = 1; i < inputs.size(); i++) {
      if (!inputs.at(i)->isConstant()) {
        return {};
      }
      arrayElements.push_back(*inputs.at(i)->as<ConstantExpr>()->value());
    }

    auto arrayConstant = makeConstantExpr(
        ARRAY(elementType), velox::Variant::array(arrayElements));

    return tryFoldCall(velox::BOOLEAN(), "in", {inputs[0], arrayConstant});
  }
  return {};
}

namespace {
// Returns the message of 'expr' if it is a cast of a call to 'failFunction'
// with a constant message. Returns std::nullopt otherwise.
std::optional<std::string_view> failureMessage(
    const Expr& expr,
    std::string_view failFunction) {
  if (!expr.isSpecialForm() ||
      expr.as<SpecialFormExpr>()->form() != SpecialForm::kCast) {
    return std::nullopt;
  }
  const auto& call = expr.inputAt(0);
  if (!call->isCall() || call->as<CallExpr>()->name() != failFunction ||
      call->inputs().size() != 1 || !call->inputAt(0)->isConstant()) {
    return std::nullopt;
  }
  const auto& message = *call->inputAt(0)->as<ConstantExpr>()->value();
  if (message.isNull()) {
    return std::nullopt;
  }
  return message.value<std::string>();
}

// Returns the number of leading inputs of 'form' whose failure fails 'form'.
// A later input may be skipped for a row, or have its failure swallowed.
size_t numFailurePropagatingInputs(SpecialForm form) {
  switch (form) {
    // IF and CASE pick a branch, COALESCE stops at the first non-null input,
    // and NULLIF skips its comparand when the value is NULL.
    case SpecialForm::kIf:
    case SpecialForm::kSwitch:
    case SpecialForm::kCase:
    case SpecialForm::kCoalesce:
    case SpecialForm::kNullIf:
      return 1;
    // Any input of AND and OR can decide the result: AND(false, 1 / 0) is
    // false. TRY(1 / 0) is NULL.
    case SpecialForm::kAnd:
    case SpecialForm::kOr:
    case SpecialForm::kTry:
      return 0;
    case SpecialForm::kCast:
    case SpecialForm::kTryCast:
    case SpecialForm::kDereference:
    case SpecialForm::kStar:
    case SpecialForm::kIn:
    case SpecialForm::kExists:
    case SpecialForm::kInArray:
    case SpecialForm::kRowConstructor:
      return std::numeric_limits<size_t>::max();
  }
  VELOX_UNREACHABLE();
}
} // namespace

ExprPtr ExprResolver::makeFailCast(
    const velox::TypePtr& type,
    std::string message) const {
  return std::make_shared<SpecialFormExpr>(
      type,
      SpecialForm::kCast,
      std::make_shared<CallExpr>(
          velox::UNKNOWN(),
          failFunction_,
          makeConstantExpr(velox::VARCHAR(), std::move(message))));
}

ExprResolver::Resolution ExprResolver::propagateFailures(
    ExprPtr node,
    std::optional<std::string> failure,
    const InputFailures& inputFailures) const {
  if (failure.has_value()) {
    return {std::move(node), std::move(failure)};
  }

  const auto& inputs = node->inputs();
  const auto failureAt = [&](size_t i) -> std::optional<std::string_view> {
    if (i < inputFailures.size() && inputFailures[i].has_value()) {
      return inputFailures[i].value();
    }
    return failureMessage(*inputs[i], failFunction_);
  };

  auto numPropagating = std::numeric_limits<size_t>::max();
  if (node->isSpecialForm()) {
    const auto form = node->as<SpecialFormExpr>()->form();
    if (form == SpecialForm::kTry && failureAt(0).has_value()) {
      return {makeConstantExpr(node->type(), node->type()->kind())};
    }
    numPropagating = numFailurePropagatingInputs(form);
  }

  for (size_t i = 0; i < std::min(numPropagating, inputs.size()); ++i) {
    if (const auto message = failureAt(i)) {
      return {std::move(node), std::string(*message)};
    }
  }

  // A failure in an input 'node' may not evaluate stops here.
  std::vector<ExprPtr> guardedInputs;
  for (size_t i = numPropagating; i < inputFailures.size(); ++i) {
    if (inputFailures[i].has_value()) {
      if (guardedInputs.empty()) {
        guardedInputs = inputs;
      }
      guardedInputs[i] = makeFailCast(inputs[i]->type(), *inputFailures[i]);
    }
  }
  if (!guardedInputs.empty()) {
    node = std::make_shared<SpecialFormExpr>(
        node->type(),
        node->as<SpecialFormExpr>()->form(),
        std::move(guardedInputs));
  }
  return {std::move(node)};
}

std::vector<ExprPtr> ExprResolver::withFailCasts(
    const std::vector<ExprPtr>& inputs,
    const InputFailures& inputFailures) const {
  auto result = inputs;
  for (size_t i = 0; i < inputFailures.size(); ++i) {
    if (inputFailures[i].has_value()) {
      result[i] = makeFailCast(inputs[i]->type(), *inputFailures[i]);
    }
  }
  return result;
}

ExprResolver::Resolution ExprResolver::tryResolveConstantIn(
    const velox::core::IExpr& expr,
    const InputNameResolver& inputNameResolver) const {
  if (!expr.is(velox::core::IExpr::Kind::kCall)) {
    return {};
  }

  const auto* call = expr.as<velox::core::CallExpr>();
  if (velox::exec::sanitizeName(call->name()) != "in" ||
      call->inputs().size() < 3) {
    return {};
  }

  const auto inListValues = std::span(call->inputs()).subspan(1);
  std::vector<const velox::core::ConstantExpr*> literals;
  literals.reserve(inListValues.size());
  for (const auto& input : inListValues) {
    if (!input->is(velox::core::IExpr::Kind::kConstant)) {
      return {};
    }
    literals.push_back(input->as<velox::core::ConstantExpr>());
  }

  auto resolvedValue = resolveWithFailure(call->inputAt(0), inputNameResolver);
  auto value = std::move(resolvedValue.expr);
  InputFailures failures;
  if (resolvedValue.failure.has_value()) {
    failures.push_back(std::move(resolvedValue.failure));
  }
  auto listInputs = [&]() {
    std::vector<ExprPtr> inputs{value};
    inputs.reserve(literals.size() + 1);
    for (const auto* literal : literals) {
      inputs.push_back(makeConstantExpr(literal->type(), literal->value()));
    }
    return inputs;
  };

  if (hook_ != nullptr) {
    if (auto rewritten = hook_(
            "in",
            failures.empty() ? listInputs()
                             : withFailCasts(listInputs(), failures))) {
      return {std::move(rewritten)};
    }
  }

  velox::TypePtr type = value->type();
  if (coercer_ != nullptr) {
    for (const auto* literal : literals) {
      type = coercer_->leastCommonSuperType(type, literal->type());
      if (type == nullptr) {
        break;
      }
    }
  }

  // A null 'type' means the inputs have no common type; UNKNOWN means every
  // input is NULL.
  if (type != nullptr && type->kind() != velox::TypeKind::UNKNOWN) {
    if (auto array = tryMakeLiteralArray(literals, type)) {
      if (!value->type()->equivalent(*type)) {
        value = coerce(value, type);
      }
      ExprPtr values = makeConstantExpr(velox::ARRAY(type), std::move(*array));
      Resolution folded;
      if (value->isConstant()) {
        folded = tryFoldCall(velox::BOOLEAN(), "in", {value, values});
        if (folded.expr != nullptr) {
          return folded;
        }
      }
      return propagateFailures(
          std::make_shared<SpecialFormExpr>(
              velox::BOOLEAN(),
              SpecialForm::kInArray,
              std::move(value),
              std::move(values)),
          std::move(folded.failure),
          failures);
    }
  }

  // A conversion that changes a value, or a type error: IN with one input per
  // literal coerces each one, or reports the error.
  auto inputs = listInputs();
  auto in = resolveIn(inputs, coercer_, *this);
  auto folded = tryFoldSpecialForm("in", inputs);
  if (folded.expr != nullptr) {
    return folded;
  }
  return propagateFailures(std::move(in), std::move(folded.failure), failures);
}

ExprResolver::Resolution ExprResolver::tryFoldCast(
    const velox::TypePtr& type,
    const ExprPtr& input,
    bool isTryCast) const {
  if (!constantEvaluator_ || !input->isConstant()) {
    return {};
  }
  return tryFold(
      std::make_shared<velox::core::CastTypedExpr>(
          type, toTypedConstant(input), isTryCast));
}

namespace {
int32_t parseLegacyRowFieldOrdinal(
    const std::string& name,
    const velox::RowType& rowType) {
  VELOX_USER_CHECK(
      boost::istarts_with(name, "field"), "Cannot resolve field: {}", name);

  const auto* start = name.c_str() + 5;
  const auto* end = name.c_str() + name.size();

  int32_t ordinal;
  auto parseResult = std::from_chars(start, end, ordinal);

  VELOX_USER_CHECK(
      parseResult.ec == std::errc{}, "Invalid legacy field name: {}", name);
  VELOX_USER_CHECK(
      parseResult.ptr == end, "Invalid legacy field name: {}", name);

  VELOX_USER_CHECK_GE(ordinal, 0, "Invalid legacy field name: {}", name);
  VELOX_USER_CHECK_LT(
      ordinal, rowType.size(), "Invalid legacy field name: {}", name);

  VELOX_USER_CHECK(
      rowType.nameOf(ordinal).empty(),
      "Cannot access named field using legacy field name: {} vs. {}",
      name,
      rowType.nameOf(ordinal));

  return ordinal;
}

bool containsSubquery(const ExprPtr& expr) {
  if (expr->isSubquery()) {
    return true;
  }
  for (const auto& input : expr->inputs()) {
    if (containsSubquery(input)) {
      return true;
    }
  }
  return false;
}

} // namespace

ExprPtr ExprResolver::resolveSqlFunction(
    const std::string& name,
    const std::vector<ExprPtr>& inputs,
    const InputFailures& inputFailures) const {
  if (sqlFunctionResolver_ == nullptr) {
    return nullptr;
  }

  // Reject recursion before the potentially expensive resolver call: a name in
  // 'inliningFunctions_' is a SQL function whose body is currently being
  // resolved, so re-entry is a recursive reference.
  VELOX_USER_CHECK(
      !inliningFunctions_.contains(name),
      "Recursive SQL function is not supported: {}",
      name);

  auto resolved = sqlFunctionResolver_(name, toTypes(inputs));
  if (!resolved.has_value()) {
    return nullptr;
  }

  // The body reads the arguments as leaves, so a failure must travel in them.
  const auto arguments = withFailCasts(inputs, inputFailures);

  // The resolver selects an overload matching the call's argument count, and
  // returns names and types 1:1, so a mismatch is an internal contract
  // violation, not a user error.
  VELOX_CHECK_EQ(
      resolved->argumentNames.size(),
      arguments.size(),
      "SQL function overload arity mismatch: {}",
      name);
  VELOX_CHECK_EQ(
      resolved->argumentTypes.size(),
      resolved->argumentNames.size(),
      "SQL function has mismatched argument names and types: {}",
      name);

  inliningFunctions_.insert(name);
  SCOPE_EXIT {
    inliningFunctions_.erase(name);
  };

  // Bind each argument, casting it to its declared type so the body operates on
  // the declared types (e.g. int -> bigint). The resolver already matched the
  // call to the signature and verified coercibility, so this only applies the
  // cast and cannot fail here.
  std::vector<ExprPtr> args;
  args.reserve(arguments.size());
  folly::F14FastMap<std::string, ExprPtr> bindings;
  for (size_t i = 0; i < arguments.size(); ++i) {
    auto arg = arguments[i]->type()->equivalent(*resolved->argumentTypes[i])
        ? arguments[i]
        : coerce(arguments[i], resolved->argumentTypes[i]);
    VELOX_USER_CHECK(
        bindings.emplace(resolved->argumentNames[i], arg).second,
        "Duplicate argument name in SQL function: {}: {}",
        resolved->argumentNames[i],
        name);
    args.push_back(arg);
  }

  // A body identifier must be one of the function's arguments; nested
  // SQL-invoked functions in the body recurse through resolveScalarTypes.
  folly::F14FastSet<std::string> usedArguments;
  auto argumentResolver = [&](const std::optional<std::string>& alias,
                              const std::string& fieldName) -> ExprPtr {
    // An alias-qualified reference is struct field access on an argument (a
    // function body has no table aliases); returning nullptr lets
    // resolveScalarTypes dereference the argument instead.
    if (alias.has_value()) {
      return nullptr;
    }
    auto it = bindings.find(fieldName);
    VELOX_USER_CHECK(
        it != bindings.end(),
        "Unknown identifier in SQL function body: {}: {}",
        fieldName,
        name);
    usedArguments.insert(fieldName);
    return it->second;
  };

  auto body = resolveScalarTypes(resolved->body, argumentResolver);

  // A subquery in the body would carry argument references that bypass
  // 'argumentResolver' -- they would be neither substituted nor counted below.
  VELOX_USER_CHECK(
      !containsSubquery(body),
      "Subqueries in SQL function bodies are not supported: {}",
      name);

  // Every argument must appear in the body; otherwise inlining would drop the
  // corresponding argument's evaluation.
  VELOX_USER_CHECK_EQ(
      usedArguments.size(),
      bindings.size(),
      "SQL function does not use all of its arguments: {}",
      name);

  // Cast the body to the declared return type. The connector should guarantee
  // coercibility; verify it so an inconsistent definition fails cleanly here
  // instead of emitting an invalid cast.
  if (!body->type()->equivalent(*resolved->returnType)) {
    VELOX_USER_CHECK(
        coercer_->coerce(body->type(), resolved->returnType).has_value(),
        "SQL function body is not coercible to its declared return type: {} to {}: {}",
        body->type()->toString(),
        resolved->returnType->toString(),
        name);
    body = coerce(body, resolved->returnType);
  }

  // TODO: Skip the wrapper when the resolved body already propagates nulls from
  // every argument (needs null-propagation analysis over the resolved body).
  if (resolved->nullWrapper) {
    body = resolved->nullWrapper(body, args);
  }

  return body;
}

const std::string* ExprResolver::findStandardFunctionName(
    StandardFunction function) const {
  if (standardFunctionNames_ == nullptr) {
    return nullptr;
  }
  auto it = standardFunctionNames_->find(function);
  return it == standardFunctionNames_->end() ? nullptr : &it->second;
}

const std::string& ExprResolver::standardFunctionName(
    StandardFunction function) const {
  const auto* name = findStandardFunctionName(function);
  VELOX_CHECK_NOT_NULL(
      name,
      "Dialect has no name for standard function: {}",
      StandardFunctionName::toName(function));
  return *name;
}

velox::core::ExprPtr ExprResolver::toDialectCall(
    const velox::core::StandardCallExpr& call) const {
  std::string name;
  switch (call.function()) {
    case StandardFunction::kAnd:
      name = velox::expression::kAnd;
      break;
    case StandardFunction::kOr:
      name = velox::expression::kOr;
      break;
    case StandardFunction::kNotEqual:
      if (findStandardFunctionName(StandardFunction::kNotEqual) == nullptr) {
        return std::make_shared<velox::core::CallExpr>(
            standardFunctionName(StandardFunction::kNot),
            std::vector<velox::core::ExprPtr>{
                std::make_shared<velox::core::CallExpr>(
                    standardFunctionName(StandardFunction::kEqual),
                    call.inputs(),
                    std::nullopt)},
            call.alias());
      }
      [[fallthrough]];
    default:
      name = standardFunctionName(call.function());
  }
  return std::make_shared<velox::core::CallExpr>(
      std::move(name), call.inputs(), call.alias());
}

ExprPtr ExprResolver::resolveScalarTypes(
    const velox::core::ExprPtr& expr,
    const InputNameResolver& inputNameResolver) const {
  auto resolution = resolveWithFailure(expr, inputNameResolver);
  if (resolution.failure.has_value()) {
    return makeFailCast(
        resolution.expr->type(), std::move(*resolution.failure));
  }
  return std::move(resolution.expr);
}

ExprResolver::Resolution ExprResolver::resolveWithFailure(
    const velox::core::ExprPtr& expr,
    const InputNameResolver& inputNameResolver) const {
  // An aggregate reaching scalar resolution is misplaced (e.g. in a WHERE
  // predicate).
  if (expr->is(velox::core::IExpr::Kind::kAggregate)) {
    VELOX_USER_FAIL(
        "Aggregate function is not allowed here: {}",
        expr->as<velox::core::AggregateCallExpr>()->name());
  }

  if (const auto* standardCall = expr->as<velox::core::StandardCallExpr>()) {
    return resolveWithFailure(toDialectCall(*standardCall), inputNameResolver);
  }

  if (const auto* fieldAccess = expr->as<velox::core::FieldAccessExpr>()) {
    const auto& name = fieldAccess->name();

    if (fieldAccess->isRootColumn()) {
      return {inputNameResolver(std::nullopt, name)};
    }

    if (const auto* root = velox::core::FieldAccessExpr::tryAsRootColumn(
            fieldAccess->input())) {
      if (auto resolved = inputNameResolver(root->name(), name)) {
        return {std::move(resolved)};
      }
    }

    auto [input, failure] =
        resolveWithFailure(fieldAccess->input(), inputNameResolver);

    VELOX_USER_CHECK(
        input->type()->isRow(),
        "Cannot access a field of a non-ROW type: '{}' {}",
        name,
        input->type()->toString());

    const auto& inputRowType = input->type()->asRow();

    std::optional<int32_t> index;
    for (auto i = 0; i < inputRowType.size(); ++i) {
      if (boost::iequals(inputRowType.nameOf(i), name)) {
        index = i;
        break;
      }
    }

    if (index.has_value()) {
      return propagateFailures(
          std::make_shared<SpecialFormExpr>(
              inputRowType.childAt(index.value()),
              SpecialForm::kDereference,
              input,
              makeConstantExpr(
                  velox::VARCHAR(), inputRowType.nameOf(index.value()))),
          std::move(failure),
          {});
    }

    const auto ordinal = parseLegacyRowFieldOrdinal(name, inputRowType);
    return propagateFailures(
        std::make_shared<SpecialFormExpr>(
            inputRowType.childAt(ordinal),
            SpecialForm::kDereference,
            input,
            makeConstantExpr(velox::INTEGER(), ordinal)),
        std::move(failure),
        {});
  }

  if (const auto* constant = expr->as<velox::core::ConstantExpr>()) {
    return {makeConstantExpr(constant->type(), constant->value())};
  }

  if (auto lambdaCall = tryResolveCallWithLambdas(
          std::dynamic_pointer_cast<const velox::core::CallExpr>(expr),
          inputNameResolver);
      lambdaCall.expr != nullptr) {
    return lambdaCall;
  }

  if (auto in = tryResolveConstantIn(*expr, inputNameResolver);
      in.expr != nullptr) {
    return in;
  }

  const auto numInputs = expr->inputs().size();
  std::vector<ExprPtr> inputs;
  inputs.reserve(numInputs);
  InputFailures failures;
  for (const auto& input : expr->inputs()) {
    auto resolved = resolveWithFailure(input, inputNameResolver);
    if (resolved.failure.has_value()) {
      failures.resize(numInputs);
      failures[inputs.size()] = std::move(resolved.failure);
    }
    inputs.push_back(std::move(resolved.expr));
  }

  if (const auto* call = expr->as<velox::core::CallExpr>()) {
    const auto name = velox::exec::sanitizeName(call->name());

    if (hook_ != nullptr) {
      auto result = failures.empty()
          ? hook_(name, inputs)
          : hook_(name, withFailCasts(inputs, failures));
      if (result != nullptr) {
        return {std::move(result)};
      }
    }

    if (auto specialForm =
            tryResolveSpecialForm(name, inputs, coercer_, *this)) {
      auto folded = tryFoldSpecialForm(name, inputs);
      if (folded.expr != nullptr) {
        return folded;
      }
      return propagateFailures(
          std::move(specialForm), std::move(folded.failure), failures);
    }

    if (auto inlined = resolveSqlFunction(name, inputs, failures)) {
      return {std::move(inlined)};
    }

    auto type = resolveScalarFunction(name, inputs, coercer_, *this);
    VELOX_CHECK_NOT_NULL(type);

    auto folded = tryFoldCall(type, name, inputs);
    if (folded.expr != nullptr) {
      return folded;
    }

    return propagateFailures(
        std::make_shared<CallExpr>(type, name, std::move(inputs)),
        std::move(folded.failure),
        failures);
  }

  if (const auto* cast = expr->as<velox::core::CastExpr>()) {
    auto folded = tryFoldCast(cast->type(), inputs[0], cast->isTryCast());
    if (folded.expr != nullptr) {
      return folded;
    }

    return propagateFailures(
        std::make_shared<SpecialFormExpr>(
            cast->type(),
            cast->isTryCast() ? SpecialForm::kTryCast : SpecialForm::kCast,
            std::move(inputs)),
        std::move(folded.failure),
        failures);
  }

  if (const auto* subquery = expr->as<velox::core::SubqueryExpr>()) {
    return {std::make_shared<SubqueryExpr>(subquery->subquery())};
  }

  if (const auto* placeholder = expr->as<velox::core::PlaceholderExpr>()) {
    return {std::make_shared<PlaceholderExpr>(
        placeholder->type(), placeholder->position())};
  }

  // Named ROW constructor: ROW(expr1 AS f1, expr2 AS f2, ...).
  if (const auto* concat = expr->as<velox::core::ConcatExpr>()) {
    auto rowType =
        velox::ROW(folly::copy(concat->fieldNames()), toTypes(inputs));
    return propagateFailures(
        std::make_shared<SpecialFormExpr>(
            rowType, SpecialForm::kRowConstructor, std::move(inputs)),
        std::nullopt,
        failures);
  }

  VELOX_NYI("Can't resolve {}", expr->toString());
}

ExprResolver::ResolvedCall ExprResolver::resolveCallTypes(
    const velox::core::ExprPtr& expr,
    const InputNameResolver& inputNameResolver,
    const char* label,
    ResolveFunc resolveFunc,
    ResolveWithCoercionsFunc resolveWithCoercionsFunc) const {
  const auto* call = expr->as<velox::core::CallExpr>();
  VELOX_USER_CHECK_NOT_NULL(
      call, "{} must be a call expression: {}", label, expr->toString());

  auto name = velox::exec::sanitizeName(call->name());

  // Find the matching lambda signature if any arguments are lambdas.
  const velox::exec::FunctionSignature* lambdaSignature{nullptr};
  if (std::ranges::any_of(call->inputs(), [](const auto& input) {
        return input->is(velox::core::IExpr::Kind::kLambda);
      })) {
    auto callExpr = std::static_pointer_cast<const velox::core::CallExpr>(expr);
    lambdaSignature = findLambdaSignature(callExpr);
    VELOX_CHECK_NOT_NULL(
        lambdaSignature,
        "Cannot resolve {} with lambda arguments: {}",
        label,
        call->toString());
  }

  // Resolve arguments.
  const auto numArgs = call->inputs().size();
  std::vector<ExprPtr> inputs;
  if (lambdaSignature == nullptr) {
    inputs = resolveScalarInputs(call->inputs(), inputNameResolver);
  } else {
    // Resolve non-lambda arguments first, then infer lambda parameter types
    // from the function signature.
    inputs.resize(numArgs);
    for (size_t i = 0; i < numArgs; ++i) {
      if (!isLambdaArgument(lambdaSignature->argumentTypes()[i])) {
        inputs[i] = resolveScalarTypes(call->inputAt(i), inputNameResolver);
      }
    }
    VELOX_CHECK(
        resolveLambdaArguments(
            call->inputs(), *lambdaSignature, inputs, inputNameResolver),
        "Cannot resolve lambda arguments for {}",
        call->toString());
  }

  // Resolve return type.
  if (coercer_ == nullptr) {
    auto returnType = resolveFunc(name, toTypes(inputs));
    return {std::move(name), std::move(inputs), returnType};
  }
  // Apply implicit type widening. For lambda-bearing calls, null out lambda
  // coercions (lambdas can't be cast) and re-resolve lambdas if non-lambda
  // inputs were coerced.
  std::vector<velox::TypePtr> coercions;
  auto returnType =
      resolveWithCoercionsFunc(name, toTypes(inputs), coercions, *coercer_);
  bool reResolveLambdas = false;
  if (lambdaSignature != nullptr && !coercions.empty()) {
    for (size_t i = 0; i < numArgs; ++i) {
      if (isLambdaArgument(lambdaSignature->argumentTypes()[i])) {
        coercions[i] = nullptr;
      } else if (coercions[i] != nullptr) {
        reResolveLambdas = true;
      }
    }
  }
  applyCoercions(inputs, coercions, *this);

  if (reResolveLambdas) {
    VELOX_CHECK(
        resolveLambdaArguments(
            call->inputs(), *lambdaSignature, inputs, inputNameResolver),
        "Cannot re-resolve lambda arguments after coercion for {}",
        call->toString());
    returnType = resolveFunc(name, toTypes(inputs));
  }

  return {std::move(name), std::move(inputs), returnType};
}

AggregateExprPtr ExprResolver::resolveAggregateTypes(
    const velox::core::ExprPtr& expr,
    const InputNameResolver& inputNameResolver) const {
  velox::core::ExprPtr filter;
  std::vector<SortKey> ordering;
  bool distinct = false;
  if (const auto* agg = expr->as<velox::core::AggregateCallExpr>()) {
    filter = agg->filter();
    for (const auto& key : agg->orderBy()) {
      ordering.emplace_back(ExprApi(key.expr), key.ascending, key.nullsFirst);
    }
    distinct = agg->isDistinct();
  }
  return resolveAggregateTypes(
      expr, inputNameResolver, filter, ordering, distinct);
}

std::vector<ExprPtr> ExprResolver::resolveScalarInputs(
    const std::vector<velox::core::ExprPtr>& inputs,
    const InputNameResolver& inputNameResolver) const {
  std::vector<ExprPtr> result;
  result.reserve(inputs.size());
  for (const auto& input : inputs) {
    result.push_back(resolveScalarTypes(input, inputNameResolver));
  }
  return result;
}

AggregateExprPtr ExprResolver::resolveSpecialFormAgg(
    const velox::core::SpecialFormAggCallExpr& expr,
    const InputNameResolver& inputNameResolver,
    const velox::core::ExprPtr& filter,
    bool distinct) const {
  VELOX_USER_CHECK(
      !distinct,
      "DISTINCT is not supported for metadata aggregate {}",
      expr.name());
  VELOX_USER_CHECK_NULL(
      filter, "FILTER is not supported for metadata aggregate {}", expr.name());

  auto inputs = resolveScalarInputs(expr.inputs(), inputNameResolver);

  return std::make_shared<SpecialFormAggExpr>(
      expr.specialAggregateKind(), std::move(inputs), expr.allowFallback());
}

ExprPtr ExprResolver::coerce(const ExprPtr& input, const velox::TypePtr& type)
    const {
  auto folded = tryFoldCast(type, input, /*isTryCast=*/false);
  if (folded.expr != nullptr) {
    return std::move(folded.expr);
  }
  if (folded.failure.has_value()) {
    return makeFailCast(type, std::move(*folded.failure));
  }
  if (input->isSubquery()) {
    return coerceSubquery(
        *input->as<SubqueryExpr>(),
        type,
        *planNodeIdGenerator_,
        *nameAllocator_);
  }
  return std::make_shared<SpecialFormExpr>(type, SpecialForm::kCast, input);
}

ExprPtr ExprResolver::coerceToBoolean(
    const ExprPtr& predicate,
    std::string_view label) const {
  if (predicate->type()->isBoolean()) {
    return predicate;
  }

  VELOX_USER_CHECK_NOT_NULL(
      coercer_, "{} must be boolean: {}", label, predicate->type()->toString());
  VELOX_USER_CHECK(
      coercer_->coerce(predicate->type(), velox::BOOLEAN()).has_value(),
      "{} must be coercible to boolean: {}",
      label,
      predicate->type()->toString());

  return coerce(predicate, velox::BOOLEAN());
}

AggregateExprPtr ExprResolver::resolveAggregateTypes(
    const velox::core::ExprPtr& expr,
    const InputNameResolver& inputNameResolver,
    const velox::core::ExprPtr& filter,
    const std::vector<SortKey>& ordering,
    bool distinct) const {
  if (const auto* special = expr->as<velox::core::SpecialFormAggCallExpr>()) {
    return resolveSpecialFormAgg(*special, inputNameResolver, filter, distinct);
  }

  auto resolved = resolveCallTypes(
      expr,
      inputNameResolver,
      "Aggregate",
      velox::exec::resolveResultType,
      velox::exec::resolveResultTypeWithCoercions);

  ExprPtr resolvedFilter;
  if (filter != nullptr) {
    resolvedFilter = coerceToBoolean(
        resolveScalarTypes(filter, inputNameResolver), "Aggregate filter");
  }

  std::vector<SortingField> sortingFields;
  sortingFields.reserve(ordering.size());
  for (const auto& key : ordering) {
    auto sortExpr = resolveScalarTypes(key.expr.expr(), inputNameResolver);
    sortingFields.push_back(
        SortingField{sortExpr, SortOrder(key.ascending, key.nullsFirst)});
  }

  return std::make_shared<AggregateExpr>(
      resolved.type,
      resolved.name,
      std::move(resolved.inputs),
      resolvedFilter,
      std::move(sortingFields),
      distinct);
}

namespace {

// Maps WindowCallExpr::BoundType to WindowExpr::BoundType.
WindowExpr::BoundType toBoundType(velox::core::WindowCallExpr::BoundType type) {
  switch (type) {
    case velox::core::WindowCallExpr::BoundType::kUnboundedPreceding:
      return WindowExpr::BoundType::kUnboundedPreceding;
    case velox::core::WindowCallExpr::BoundType::kPreceding:
      return WindowExpr::BoundType::kPreceding;
    case velox::core::WindowCallExpr::BoundType::kCurrentRow:
      return WindowExpr::BoundType::kCurrentRow;
    case velox::core::WindowCallExpr::BoundType::kFollowing:
      return WindowExpr::BoundType::kFollowing;
    case velox::core::WindowCallExpr::BoundType::kUnboundedFollowing:
      return WindowExpr::BoundType::kUnboundedFollowing;
  }
  VELOX_UNREACHABLE();
}

// Maps WindowCallExpr::WindowType to WindowExpr::WindowType.
WindowExpr::WindowType toWindowType(
    velox::core::WindowCallExpr::WindowType type) {
  switch (type) {
    case velox::core::WindowCallExpr::WindowType::kRange:
      return WindowExpr::WindowType::kRange;
    case velox::core::WindowCallExpr::WindowType::kRows:
      return WindowExpr::WindowType::kRows;
    case velox::core::WindowCallExpr::WindowType::kGroups:
      return WindowExpr::WindowType::kGroups;
  }
  VELOX_UNREACHABLE();
}

} // namespace

WindowExprPtr ExprResolver::resolveWindowTypes(
    const velox::core::WindowCallExpr& windowCall,
    const InputNameResolver& inputNameResolver) const {
  // Build a plain CallExpr from the WindowCallExpr for type resolution.
  auto callExpr = std::make_shared<velox::core::CallExpr>(
      windowCall.name(), windowCall.inputs(), std::nullopt);

  auto resolved = resolveCallTypes(
      callExpr,
      inputNameResolver,
      "Window function",
      velox::exec::resolveWindowResultType,
      velox::exec::resolveWindowResultTypeWithCoercions);

  // Resolve partition keys.
  std::vector<ExprPtr> partitionKeys;
  partitionKeys.reserve(windowCall.partitionKeys().size());
  for (const auto& key : windowCall.partitionKeys()) {
    partitionKeys.push_back(resolveScalarTypes(key, inputNameResolver));
  }

  // Resolve ordering.
  std::vector<SortingField> ordering;
  ordering.reserve(windowCall.orderByKeys().size());
  for (const auto& key : windowCall.orderByKeys()) {
    auto sortExpr = resolveScalarTypes(key.expr, inputNameResolver);
    ordering.push_back(
        SortingField{sortExpr, SortOrder(key.ascending, key.nullsFirst)});
  }

  // Resolve frame.
  const auto& frame = windowCall.frame();
  auto startType = frame.has_value()
      ? toBoundType(frame->startType)
      : WindowExpr::BoundType::kUnboundedPreceding;
  ExprPtr startValue;
  if (frame.has_value() && frame->startValue) {
    startValue = resolveScalarTypes(frame->startValue, inputNameResolver);
  }

  auto endType = frame.has_value() ? toBoundType(frame->endType)
                                   : WindowExpr::BoundType::kUnboundedFollowing;
  ExprPtr endValue;
  if (frame.has_value() && frame->endValue) {
    endValue = resolveScalarTypes(frame->endValue, inputNameResolver);
  }

  auto windowType = frame.has_value() ? toWindowType(frame->type)
                                      : WindowExpr::WindowType::kRange;

  // SQL standard: when ORDER BY is present and no frame is specified, the
  // default is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW. When ORDER BY
  // is absent, the default is RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED
  // FOLLOWING (entire partition).
  if (!frame.has_value() && !ordering.empty() &&
      endType == WindowExpr::BoundType::kUnboundedFollowing) {
    endType = WindowExpr::BoundType::kCurrentRow;
  }

  WindowExpr::Frame resolvedFrame{
      windowType, startType, startValue, endType, endValue};

  return std::make_shared<WindowExpr>(
      resolved.type,
      resolved.name,
      std::move(resolved.inputs),
      std::move(partitionKeys),
      std::move(ordering),
      std::move(resolvedFrame),
      windowCall.isIgnoreNulls());
}

} // namespace facebook::axiom::logical_plan

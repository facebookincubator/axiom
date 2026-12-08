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

#include "axiom/logical_plan/TableFunction.h"

#include <folly/container/F14Set.h>

#include "velox/common/base/Exceptions.h"
#include "velox/core/Expressions.h"
#include "velox/expression/SignatureBinder.h"

namespace facebook::axiom::logical_plan {

namespace {

const auto& parameterKindNames() {
  static const folly::
      F14FastMap<TableFunctionSignature::Parameter::Kind, std::string_view>
          kNames = {
              {TableFunctionSignature::Parameter::Kind::kTable, "TABLE"},
              {TableFunctionSignature::Parameter::Kind::kConstant, "CONSTANT"},
          };
  return kNames;
}

} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(
    TableFunctionSignature::Parameter,
    Kind,
    parameterKindNames);

namespace {

// The type of 'parameter''s default: the parameter's type, or the default's
// inferred type when the parameter's type uses a variable. A NULL infers its
// kind's type.
velox::TypePtr defaultType(
    const TableFunctionSignature& signature,
    const TableFunctionSignature::Parameter& parameter) {
  if (auto type = velox::exec::SignatureBinder::tryResolveType(
          parameter.type, signature.argumentSignature().variables(), {})) {
    return type;
  }
  const auto& value = *parameter.defaultValue;
  if (value.isNull()) {
    return velox::createScalarType(value.kind());
  }
  return value.inferType();
}

// Returns true if 'type' is a row whose fields all have names.
bool isNamedRow(const velox::exec::TypeSignature& type) {
  if (type.baseName() != "row") {
    return false;
  }
  return std::ranges::all_of(type.parameters(), [](const auto& field) {
    return field.rowFieldName().has_value();
  });
}

// Returns true if 'type' is a row whose fields are all named or all unnamed.
bool isTableRow(const velox::exec::TypeSignature& type) {
  if (type.baseName() != "row") {
    return false;
  }
  return isNamedRow(type) ||
      std::ranges::none_of(type.parameters(), [](const auto& field) {
           return field.rowFieldName().has_value();
         });
}

// The parameters as the arguments of a scalar function returning
// 'outputType'.
velox::exec::FunctionSignaturePtr makeArgumentSignature(
    std::unordered_map<std::string, velox::exec::SignatureVariable> variables,
    const std::vector<TableFunctionSignature::Parameter>& parameters,
    const velox::exec::TypeSignature& outputType) {
  std::vector<velox::exec::TypeSignature> types;
  std::vector<bool> constants;
  for (const auto& parameter : parameters) {
    types.push_back(parameter.type);
    constants.push_back(
        parameter.kind == TableFunctionSignature::Parameter::Kind::kConstant);
  }
  return std::make_shared<velox::exec::FunctionSignature>(
      std::move(variables),
      outputType,
      std::move(types),
      std::move(constants),
      /*variableArity=*/false);
}

// The type of the kHints parameter.
const velox::exec::TypeSignature& hintsType() {
  static const auto kType =
      velox::exec::parseTypeSignature("map(varchar, varchar)");
  return kType;
}

// Returns whether 'parameters' include kHints. Throws a user error unless that
// parameter, if any, and 'hintNames' meet TableFunctionSignature's invariants.
bool checkHints(
    const std::vector<TableFunctionSignature::Parameter>& parameters,
    const std::optional<std::vector<std::string>>& hintNames) {
  const auto it = std::ranges::find(
      parameters,
      TableFunctionSignature::kHints,
      &TableFunctionSignature::Parameter::name);
  if (it != parameters.end()) {
    VELOX_USER_CHECK(
        it->kind == TableFunctionSignature::Parameter::Kind::kConstant,
        "Hints parameter must be a constant");
    VELOX_USER_CHECK(
        it->type == hintsType(),
        "Hints parameter must be of type {}: {}",
        hintsType().toString(),
        it->type.toString());
    VELOX_USER_CHECK(!it->nullable, "Hints parameter must not be nullable");
    VELOX_USER_CHECK(
        it->defaultValue.has_value(), "Hints parameter must have a default");
    VELOX_USER_CHECK(
        !it->defaultValue->isNull() &&
            it->defaultValue->kind() == velox::TypeKind::MAP &&
            it->defaultValue->map().empty(),
        "Hints parameter's default must be an empty map");
  }
  if (!hintNames.has_value()) {
    return it != parameters.end();
  }
  VELOX_USER_CHECK(
      it != parameters.end(), "Hint names require a hints parameter");
  folly::F14FastSet<std::string_view> names;
  for (const auto& name : *hintNames) {
    VELOX_USER_CHECK(!name.empty(), "Hint name is empty");
    VELOX_USER_CHECK(names.insert(name).second, "Duplicate hint: {}", name);
  }
  return true;
}

} // namespace

TableFunctionSignature::TableFunctionSignature(
    std::unordered_map<std::string, velox::exec::SignatureVariable> variables,
    std::vector<TableFunctionSignature::Parameter> parameters,
    velox::exec::TypeSignature outputType,
    std::optional<std::vector<std::string>> hintNames)
    : parameters_{std::move(parameters)},
      outputType_{std::move(outputType)},
      hintNames_{std::move(hintNames)},
      hasHints_{checkHints(parameters_, hintNames_)},
      argumentSignature_{makeArgumentSignature(
          std::move(variables),
          parameters_,
          outputType_)} {
  folly::F14FastSet<std::string_view> names;
  for (const auto& parameter : parameters_) {
    VELOX_USER_CHECK(!parameter.name.empty(), "Parameter name is empty");
    VELOX_USER_CHECK(
        names.insert(parameter.name).second,
        "Duplicate parameter: {}",
        parameter.name);

    if (parameter.kind == TableFunctionSignature::Parameter::Kind::kTable) {
      VELOX_USER_CHECK(
          isTableRow(parameter.type),
          "Table parameter must be a row whose fields are all named or all "
          "unnamed: {} {}",
          parameter.name,
          parameter.type.toString());
      VELOX_USER_CHECK(
          !parameter.nullable && !parameter.defaultValue.has_value(),
          "Table parameter must not be nullable or have a default: {}",
          parameter.name);
    } else {
      VELOX_USER_CHECK(
          parameter.nullable || !parameter.defaultValue.has_value() ||
              !parameter.defaultValue->isNull(),
          "Default of a non-nullable parameter must not be NULL: {}",
          parameter.name);
      if (parameter.defaultValue.has_value()) {
        const auto type = defaultType(*this, parameter);
        VELOX_USER_CHECK(
            parameter.defaultValue->isNull() ||
                parameter.defaultValue->isTypeCompatible(type),
            "Default must be a value of the parameter's type: {} {}",
            parameter.name,
            type->toString());
      }
    }
  }

  VELOX_USER_CHECK(
      isNamedRow(outputType_),
      "Output type must be a row of named fields: {}",
      outputType_.toString());
}

bool TableFunctionSignature::acceptsHint(std::string_view name) const {
  VELOX_CHECK(hasHints_, "Signature has no hints parameter");
  return !hintNames_.has_value() ||
      std::ranges::find(*hintNames_, name) != hintNames_->end();
}

namespace {

// 'row', a row type signature, as a relation: "table(a bigint)" for
// "row(a bigint)".
std::string toTableString(const velox::exec::TypeSignature& row) {
  const auto text = row.toString();
  VELOX_CHECK(text.starts_with("row("), "Expected a row: {}", text);
  return "table" + text.substr(3);
}

} // namespace

std::string TableFunctionSignature::toString() const {
  std::vector<std::string> parameters;
  parameters.reserve(parameters_.size());
  for (const auto& parameter : parameters_) {
    auto text = fmt::format(
        "{} {}",
        parameter.name,
        parameter.kind == Parameter::Kind::kTable
            ? toTableString(parameter.type)
            : parameter.type.toString());
    if (parameter.defaultValue.has_value()) {
      text += fmt::format(
          " = {}",
          parameter.defaultValue->toJson(defaultType(*this, parameter)));
    }
    parameters.push_back(std::move(text));
  }
  return fmt::format(
      "({}) -> {}", folly::join(", ", parameters), toTableString(outputType_));
}

TableFunctionSignature::Builder& TableFunctionSignature::Builder::typeVariable(
    std::string_view name) {
  variables_.typeVariable(std::string(name));
  return *this;
}

TableFunctionSignature::Builder&
TableFunctionSignature::Builder::knownTypeVariable(std::string_view name) {
  variables_.knownTypeVariable(std::string(name));
  return *this;
}

TableFunctionSignature::Builder&
TableFunctionSignature::Builder::comparableTypeVariable(std::string_view name) {
  variables_.comparableTypeVariable(std::string(name));
  return *this;
}

TableFunctionSignature::Builder&
TableFunctionSignature::Builder::orderableTypeVariable(std::string_view name) {
  variables_.orderableTypeVariable(std::string(name));
  return *this;
}

TableFunctionSignature::Builder&
TableFunctionSignature::Builder::integerVariable(
    std::string_view name,
    std::optional<std::string> constraint) {
  variables_.integerVariable(std::string(name), std::move(constraint));
  return *this;
}

namespace {

TableFunctionSignature::Parameter makeConstant(
    std::string_view name,
    std::string_view type,
    bool nullable,
    std::optional<velox::Variant> defaultValue) {
  return {
      .name = std::string(name),
      .kind = TableFunctionSignature::Parameter::Kind::kConstant,
      .type = velox::exec::parseTypeSignature(std::string(type)),
      .nullable = nullable,
      .defaultValue = std::move(defaultValue),
  };
}

} // namespace

TableFunctionSignature::Builder& TableFunctionSignature::Builder::table(
    std::string_view name,
    std::string_view type) {
  parameters_.push_back({
      .name = std::string(name),
      .kind = TableFunctionSignature::Parameter::Kind::kTable,
      .type = velox::exec::parseTypeSignature(std::string(type)),
      .nullable = false,
      .defaultValue = std::nullopt,
  });
  return *this;
}

TableFunctionSignature::Builder& TableFunctionSignature::Builder::constant(
    std::string_view name,
    std::string_view type,
    std::optional<velox::Variant> defaultValue) {
  parameters_.push_back(
      makeConstant(name, type, /*nullable=*/false, std::move(defaultValue)));
  return *this;
}

TableFunctionSignature::Builder&
TableFunctionSignature::Builder::nullableConstant(
    std::string_view name,
    std::string_view type,
    std::optional<velox::Variant> defaultValue) {
  parameters_.push_back(
      makeConstant(name, type, /*nullable=*/true, std::move(defaultValue)));
  return *this;
}

TableFunctionSignature::Builder& TableFunctionSignature::Builder::withHints() {
  parameters_.push_back({
      .name = std::string(kHints),
      .kind = Parameter::Kind::kConstant,
      .type = hintsType(),
      .nullable = false,
      .defaultValue = velox::Variant::map({}),
  });
  return *this;
}

TableFunctionSignature::Builder& TableFunctionSignature::Builder::withHints(
    std::vector<std::string> names) {
  hintNames_ = std::move(names);
  return withHints();
}

TableFunctionSignature::Builder& TableFunctionSignature::Builder::outputType(
    std::string_view type) {
  outputType_.emplace(velox::exec::parseTypeSignature(std::string(type)));
  return *this;
}

TableFunctionSignature TableFunctionSignature::Builder::build() {
  VELOX_USER_CHECK(
      outputType_.has_value(),
      "Table function signature must have an output type");
  // Built only to apply Velox's rules to the variables and take them.
  for (const auto& parameter : parameters_) {
    const auto type = parameter.type.toString();
    if (parameter.kind == Parameter::Kind::kTable) {
      variables_.argumentType(type);
    } else {
      variables_.constantArgumentType(type);
    }
  }
  auto variables =
      variables_.returnType(outputType_->toString()).build()->variables();
  return TableFunctionSignature(
      std::move(variables),
      std::move(parameters_),
      std::move(*outputType_),
      std::move(hintNames_));
}

namespace {

// Projects 'builder' to columns 'names', resolved by name.
void projectNames(PlanBuilder& builder, const std::vector<std::string>& names) {
  std::vector<ExprApi> columns;
  columns.reserve(names.size());
  for (const auto& name : names) {
    columns.push_back(Col(name));
  }
  builder.project(columns);
}

// Returns 'plan' resolving columns by name.
PlanBuilder byName(PlanBuilder plan) {
  return plan.columnsById() ? plan.byColumnName() : std::move(plan);
}

// Casts each column of 'builder' whose type differs from 'type''s at its
// position. 'builder' has 'type''s columns, by name and in order.
void castTo(PlanBuilder& builder, const velox::RowType& type) {
  const auto& actual = *builder.planNode()->outputType();
  bool needsCast = false;
  std::vector<ExprApi> columns;
  columns.reserve(type.size());
  for (size_t i = 0; i < type.size(); ++i) {
    const auto& name = type.nameOf(i);
    if (actual.childAt(i)->equivalent(*type.childAt(i))) {
      columns.push_back(Col(name));
    } else {
      needsCast = true;
      columns.push_back(Cast(type.childAt(i), Col(name)).as(name));
    }
  }
  if (needsCast) {
    builder.project(columns);
  }
}

// Projects 'builder', a table argument, to the columns 'parameter' declares:
// by name for named fields, or by position, as c0, c1, ..., for unnamed ones.
// Returns their names. Fails if a named column is missing, or if an argument
// for unnamed fields has a different number of columns.
std::vector<std::string> projectArgument(
    PlanBuilder& builder,
    const TableFunctionSignature::Parameter& parameter,
    std::string_view functionName) {
  const auto& fields = parameter.type.parameters();
  std::vector<std::string> names;
  names.reserve(fields.size());
  if (isNamedRow(parameter.type)) {
    for (const auto& field : fields) {
      names.push_back(*field.rowFieldName());
    }
    projectNames(builder, names);
    return names;
  }

  const auto columns = builder.findOrAssignOutputNames();
  VELOX_USER_CHECK_EQ(
      columns.size(),
      fields.size(),
      "Table argument must have exactly {} columns: {}({})",
      fields.size(),
      functionName,
      parameter.name);
  std::vector<ExprApi> projections;
  projections.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    names.push_back(fmt::format("c{}", i));
    projections.push_back(columns[i].toCol().as(names.back()));
  }
  builder.project(projections);
  return names;
}

using Kind = TableFunctionSignature::Parameter::Kind;

// The argument a parameter binds to: one of the call's, or the parameter's
// default.
struct BoundArgument {
  // Index in the call's arguments, or std::nullopt for the default.
  std::optional<size_t> index;
  // A constant parameter's value: the call's argument, or the default.
  ConstantExprPtr constant;
};

// 'parameter''s default, with its type.
ConstantExprPtr makeDefault(
    const TableFunctionSignature& signature,
    const TableFunctionSignature::Parameter& parameter) {
  auto type = defaultType(signature, parameter);
  auto value = parameter.defaultValue->isNull()
      ? velox::Variant::null(type->kind())
      : *parameter.defaultValue;
  return std::make_shared<ConstantExpr>(
      std::move(type), std::make_shared<velox::Variant>(std::move(value)));
}

// Binds 'call''s arguments to 'signature''s parameters, in parameter order:
// positional arguments in order, then named ones by name, and defaults for the
// ones the call omits.
std::vector<BoundArgument> bindArguments(
    const TableFunctionCall& call,
    const TableFunctionSignature& signature) {
  const auto& parameters = signature.parameters();
  std::vector<BoundArgument> bound(parameters.size());
  bool sawNamed = false;
  size_t numPositional = 0;
  for (size_t i = 0; i < call.arguments.size(); ++i) {
    const auto& argument = call.arguments[i];
    size_t index;
    if (argument.name.has_value()) {
      sawNamed = true;
      const auto it =
          std::ranges::find_if(parameters, [&](const auto& parameter) {
            return parameter.name == *argument.name;
          });
      VELOX_USER_CHECK(
          it != parameters.end(),
          "Unknown argument: {}({})",
          call.name,
          *argument.name);
      index = it - parameters.begin();
    } else {
      VELOX_USER_CHECK(
          !sawNamed,
          "Positional argument must not follow a named one: {}",
          call.name);
      VELOX_USER_CHECK_LT(
          numPositional,
          parameters.size(),
          "Too many arguments: {}",
          call.name);
      index = numPositional++;
    }
    const auto& parameter = parameters[index];
    VELOX_USER_CHECK(
        !bound[index].index.has_value(),
        "Argument passed twice: {}({})",
        call.name,
        parameter.name);
    const bool isTable =
        std::holds_alternative<TableFunctionCall::Argument::TablePlanner>(
            argument.value);
    VELOX_USER_CHECK_EQ(
        isTable,
        parameter.kind == Kind::kTable,
        "{}: {}({})",
        isTable ? "Argument must be a constant" : "Argument must be a table",
        call.name,
        parameter.name);
    bound[index].index = i;
    if (!isTable) {
      const auto& expr = std::get<ExprApi>(argument.value).expr();
      VELOX_CHECK(
          expr->is(velox::core::IExpr::Kind::kConstant),
          "Constant argument must be a literal: {}({})",
          call.name,
          parameter.name);
      const auto* literal = expr->as<velox::core::ConstantExpr>();
      bound[index].constant = std::make_shared<ConstantExpr>(
          literal->type(), std::make_shared<velox::Variant>(literal->value()));
    }
  }

  for (size_t i = 0; i < parameters.size(); ++i) {
    const auto& parameter = parameters[i];
    VELOX_USER_CHECK(
        bound[i].index.has_value() || parameter.defaultValue.has_value(),
        "Missing argument: {}({})",
        call.name,
        parameter.name);
    if (parameter.kind == Kind::kConstant) {
      if (!bound[i].index.has_value()) {
        bound[i].constant = makeDefault(signature, parameter);
      }
      VELOX_USER_CHECK(
          parameter.nullable || !bound[i].constant->isNull(),
          "Argument must not be NULL: {}({})",
          call.name,
          parameter.name);
    }
  }
  return bound;
}

// The coercions that bind a call's argument types to a signature, one per
// parameter, with a null type for an argument that needs none, their total
// cost, and the output type with the variables bound.
struct BoundTypes {
  std::vector<velox::Coercion> coercions;
  int32_t cost{0};
  velox::RowTypePtr outputType;
};

// Binds 'actualTypes' to 'signature', exactly when 'coercer' is null.
BoundTypes bindTypes(
    std::string_view functionName,
    const TableFunctionSignature& signature,
    const std::vector<velox::TypePtr>& actualTypes,
    const velox::TypeCoercer* coercer) {
  velox::exec::SignatureBinder binder(
      signature.argumentSignature(),
      actualTypes,
      coercer != nullptr ? *coercer : velox::TypeCoercer::defaults());
  BoundTypes bound;
  const bool success = coercer != nullptr
      ? binder.tryBindWithCoercions(bound.coercions)
      : binder.tryBind();
  if (!success) {
    std::vector<std::string> names;
    for (const auto& parameter : signature.parameters()) {
      names.push_back(parameter.name);
    }
    VELOX_USER_FAIL(
        "Arguments do not match the signature: {}{}. Arguments: {}",
        functionName,
        signature.toString(),
        velox::ROW(std::move(names), actualTypes)->toString());
  }
  bound.coercions.resize(actualTypes.size());
  for (const auto& coercion : bound.coercions) {
    bound.cost += coercion.cost;
  }

  // Every variable appears in a parameter's type, so binding resolves them.
  bound.outputType = velox::asRowType(binder.tryResolveReturnType());
  VELOX_CHECK_NOT_NULL(bound.outputType);
  return bound;
}

// A call bound to one of its function's signatures.
struct Binding {
  const TableFunctionSignature* signature{nullptr};
  // One per parameter.
  std::vector<BoundArgument> arguments;
  // The type of each argument: a table's as a row of its parameter's columns.
  std::vector<velox::TypePtr> actualTypes;
  // A table argument's plan, projected to its parameter's columns, which the
  // first read takes.
  std::vector<std::optional<PlanBuilder>> firstPlans;
  BoundTypes types;
};

// Binds 'call' to 'signature'. 'plans' holds the plan of each table argument
// of the call, by the argument's index.
Binding bindSignature(
    const TableFunctionCall& call,
    const TableFunctionSignature& signature,
    const std::vector<std::optional<PlanBuilder>>& plans,
    const velox::TypeCoercer* coercer) {
  Binding binding{
      .signature = &signature,
      .arguments = bindArguments(call, signature),
  };
  const auto& parameters = signature.parameters();
  binding.firstPlans.resize(parameters.size());
  for (size_t i = 0; i < parameters.size(); ++i) {
    const auto& index = binding.arguments[i].index;
    if (parameters[i].kind == Kind::kTable) {
      binding.firstPlans[i].emplace(*plans[*index]);
      auto names =
          projectArgument(*binding.firstPlans[i], parameters[i], call.name);
      binding.actualTypes.push_back(
          velox::ROW(
              std::move(names),
              binding.firstPlans[i]->planNode()->outputType()->children()));
    } else {
      binding.actualTypes.push_back(binding.arguments[i].constant->type());
    }
  }
  binding.types = bindTypes(call.name, signature, binding.actualTypes, coercer);
  return binding;
}

// Binds 'call' to the signature of 'function' that its arguments match at the
// lowest coercion cost. With one signature, fails as binding to it fails.
Binding bindBestSignature(
    const TableFunctionCall& call,
    const TableFunction& function,
    const velox::TypeCoercer* coercer) {
  // An error planning a table argument fails the call with its own message,
  // not as a signature mismatch.
  std::vector<std::optional<PlanBuilder>> plans(call.arguments.size());
  for (size_t i = 0; i < call.arguments.size(); ++i) {
    if (const auto* planner =
            std::get_if<TableFunctionCall::Argument::TablePlanner>(
                &call.arguments[i].value)) {
      plans[i].emplace(byName((*planner)()));
    }
  }
  if (function.signatures.size() == 1) {
    return bindSignature(call, function.signatures.front(), plans, coercer);
  }

  std::optional<Binding> best;
  bool ambiguous = false;
  for (const auto& signature : function.signatures) {
    try {
      auto binding = bindSignature(call, signature, plans, coercer);
      if (!best.has_value() || binding.types.cost < best->types.cost) {
        best = std::move(binding);
        ambiguous = false;
      } else if (binding.types.cost == best->types.cost) {
        ambiguous = true;
      }
    } catch (const velox::VeloxUserError&) {
      // The arguments do not match this signature.
    }
  }

  std::vector<std::string> signatures;
  for (const auto& signature : function.signatures) {
    signatures.push_back(call.name + signature.toString());
  }
  VELOX_USER_CHECK(
      best.has_value(),
      "Arguments match none of the signatures: {}",
      folly::join("; ", signatures));
  VELOX_USER_CHECK(
      !ambiguous,
      "Arguments match more than one signature: {}",
      folly::join("; ", signatures));
  return std::move(*best);
}

// Returns 'constant' coerced to 'type', a literal. 'evaluator' casts a value
// the coercion changes.
ExprApi coerce(
    const ConstantExpr& constant,
    const velox::TypePtr& type,
    const ExprResolver::ConstantEvaluator& evaluator,
    std::string_view functionName,
    std::string_view parameterName) {
  if (auto value =
          ConstantExpr::tryConvert(*constant.value(), constant.type(), type)) {
    return Lit(std::move(*value), type);
  }
  auto value = evaluator(
      std::make_shared<velox::core::CastTypedExpr>(
          type,
          std::make_shared<velox::core::ConstantTypedExpr>(
              constant.type(), *constant.value()),
          /*isTryCast=*/false));
  if (value.hasError()) {
    VELOX_USER_FAIL(
        "Cannot coerce argument: {}({}) to {}: {}",
        functionName,
        parameterName,
        type->toString(),
        value.error().message());
  }
  return Lit(std::move(value).value(), type);
}

// Returns the hints in 'map', the kHints argument of a call of 'functionName'
// bound to 'signature', by name. Throws a user error if a value is NULL or
// 'signature' does not accept a name.
folly::F14FastMap<std::string, std::string> readHints(
    const velox::Variant& map,
    const TableFunctionSignature& signature,
    std::string_view functionName) {
  // The parameter is not nullable, so binding rejects a NULL map.
  VELOX_CHECK(!map.isNull());
  folly::F14FastMap<std::string, std::string> result;
  for (const auto& [name, value] : map.map()) {
    const auto& hintName = name.value<std::string>();
    VELOX_USER_CHECK(
        !value.isNull(),
        "Hint value must not be NULL: {}({})",
        functionName,
        hintName);
    VELOX_USER_CHECK(
        signature.acceptsHint(hintName),
        "Unknown hint: {}({})",
        functionName,
        hintName);
    result.emplace(hintName, value.value<std::string>());
  }
  return result;
}

} // namespace

TableFunctionArguments::TableFunctionArguments(
    const TableFunction& function,
    PlanBuilder::Context context,
    TableFunctionCall call)
    : name_{call.name}, function_{function}, context_{std::move(context)} {
  context_.columnsById = false;
  auto binding = bindBestSignature(call, function_, context_.coercer);
  signature_ = binding.signature;
  const auto& parameters = binding.signature->parameters();
  outputType_ = std::move(binding.types.outputType);
  for (size_t i = 0; i < parameters.size(); ++i) {
    const auto& index = binding.arguments[i].index;
    const auto& coerced = binding.types.coercions[i].type;
    const auto& type = coerced != nullptr ? coerced : binding.actualTypes[i];
    if (parameters[i].kind == Kind::kTable) {
      tables_.emplace(
          parameters[i].name,
          BoundTable{
              .planner = std::get<TableFunctionCall::Argument::TablePlanner>(
                  call.arguments[*index].value),
              .parameter = &parameters[i],
              // The coercion's row has no field names; the argument's has.
              .type = velox::ROW(
                  velox::asRowType(binding.actualTypes[i])->names(),
                  velox::asRowType(type)->children()),
              .firstPlan = std::move(binding.firstPlans[i]),
          });
    } else {
      const auto& constant = *binding.arguments[i].constant;
      if (parameters[i].name == TableFunctionSignature::kHints) {
        hints_ = readHints(*constant.value(), *signature_, name_);
      }
      constants_.emplace(
          parameters[i].name,
          coerced != nullptr ? coerce(
                                   constant,
                                   coerced,
                                   context_.constantEvaluator,
                                   name_,
                                   parameters[i].name)
                             : Lit(*constant.value(), constant.type()));
    }
  }
}

bool TableFunctionArguments::has(std::string_view name) const {
  return tables_.contains(name) || constants_.contains(name);
}

PlanBuilder TableFunctionArguments::expand() const {
  auto builder = function_.expand(*this);
  std::vector<std::string> names;
  for (const auto& name : builder.outputNames()) {
    names.push_back(name.value_or(""));
  }
  const auto actual = velox::ROW(std::move(names), builder.outputTypes());
  VELOX_CHECK(
      actual->equivalent(*outputType_) &&
          actual->names() == outputType_->names(),
      "Table function returned the wrong columns: {} returned {}, expected {}",
      name_,
      actual->toString(),
      outputType_->toString());
  return builder;
}

PlanBuilder TableFunctionArguments::table(std::string_view name) const {
  const auto it = tables_.find(name);
  VELOX_CHECK(it != tables_.end(), "Unknown table argument: {}", name);
  auto& table = it->second;
  if (table.firstPlan.has_value()) {
    auto plan = std::move(*table.firstPlan);
    table.firstPlan.reset();
    castTo(plan, *table.type);
    return plan;
  }
  auto plan = byName(table.planner());
  projectArgument(plan, *table.parameter, name_);
  castTo(plan, *table.type);
  return plan;
}

const ExprApi& TableFunctionArguments::constant(std::string_view name) const {
  const auto it = constants_.find(name);
  VELOX_CHECK(it != constants_.end(), "Unknown constant argument: {}", name);
  return it->second;
}

ExprApi TableFunctionArguments::constant(
    std::string_view name,
    const ExprApi& otherwise) const {
  const auto it = constants_.find(name);
  return it == constants_.end() ? otherwise : it->second;
}

std::optional<std::string> TableFunctionArguments::hint(
    std::string_view name) const {
  VELOX_CHECK(
      signature_->acceptsHint(name),
      "Hint not accepted by the signature: {}({})",
      name_,
      name);
  const auto it = hints_.find(name);
  if (it == hints_.end()) {
    return std::nullopt;
  }
  return it->second;
}

std::string TableFunctionArguments::hint(
    std::string_view name,
    std::string_view otherwise) const {
  return hint(name).value_or(std::string(otherwise));
}

bool TableFunctionArguments::boolHint(std::string_view name, bool otherwise)
    const {
  const auto value = hint(name);
  if (!value.has_value()) {
    return otherwise;
  }
  VELOX_USER_CHECK(
      *value == "true" || *value == "false",
      "Hint must be 'true' or 'false': {}({}): {}",
      name_,
      name,
      *value);
  return *value == "true";
}

PlanBuilder TableFunctionArguments::newPlan() const {
  return PlanBuilder(context_);
}

bool TableFunctionRegistry::registerFunction(
    std::string_view name,
    TableFunction function) {
  return registerFunction(
      std::vector<std::string>{std::string(name)}, std::move(function));
}

bool TableFunctionRegistry::registerFunction(
    const std::vector<std::string>& aliases,
    TableFunction function) {
  VELOX_USER_CHECK(!aliases.empty(), "Table function must have a name");
  folly::F14FastSet<std::string_view> unique;
  for (const auto& alias : aliases) {
    VELOX_USER_CHECK(
        unique.insert(alias).second,
        "Duplicate alias of table function: {}",
        alias);
  }
  VELOX_USER_CHECK(
      !function.signatures.empty(),
      "Table function must have a signature: {}",
      aliases.front());
  VELOX_USER_CHECK(
      function.expand != nullptr,
      "Table function must have an expander: {}",
      aliases.front());
  VELOX_USER_CHECK(
      !function.metadata.owner.empty(),
      "Table function must have an owner: {}",
      aliases.front());
  if (std::ranges::any_of(aliases, [&](const auto& name) {
        return functions_.contains(name);
      })) {
    return false;
  }
  auto shared = std::make_shared<const TableFunction>(std::move(function));
  for (const auto& name : aliases) {
    functions_.emplace(name, shared);
  }
  return true;
}

const TableFunction* TableFunctionRegistry::find(std::string_view name) const {
  const auto it = functions_.find(name);
  return it == functions_.end() ? nullptr : it->second.get();
}

std::vector<std::string> TableFunctionRegistry::names() const {
  std::vector<std::string> names;
  names.reserve(functions_.size());
  for (const auto& [name, function] : functions_) {
    names.push_back(name);
  }
  return names;
}

} // namespace facebook::axiom::logical_plan

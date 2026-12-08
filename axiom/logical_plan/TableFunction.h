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

#include "axiom/common/Enums.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "velox/expression/FunctionSignature.h"

namespace facebook::axiom::logical_plan {

/// The parameters of a table function, in positional order, and the relation
/// it returns. Types are Velox type signatures, so a function can take and
/// return types it binds to variables, as Velox scalar functions do:
///
///   TableFunctionSignature::Builder()
///       .orderableTypeVariable("T")
///       .table("edges", "row(src T, dst T)")
///       .constant("max_iterations", "integer")
///       .constant("bidirectional", "boolean", Variant(false))
///       .outputType("row(vertex_id T, component_id T)")
///       .build();
class TableFunctionSignature {
 public:
  /// The name of the parameter that carries a call's hints: a map(varchar,
  /// varchar) of hint names to values, empty by default. Hints say how the
  /// function runs, never what it returns. A function reads them with
  /// TableFunctionArguments::hint().
  static constexpr std::string_view kHints{"hints"};

  /// A parameter of a table function.
  struct Parameter {
    enum class Kind {
      /// A relation the function reads.
      kTable,
      /// A scalar value, fixed for the call.
      kConstant,
    };

    AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Kind);

    /// Not empty and unique within the signature. A named argument binds to
    /// the parameter whose name it matches exactly.
    std::string name;

    Kind kind;

    /// A table's type is a row of the columns the function receives. With
    /// named fields, as in "row(src T, dst T)", they are the argument's
    /// columns of those names. With unnamed fields, as in "row(T, T)", they
    /// are the argument's columns by position, and the argument must have
    /// exactly that many; the function reads them as c0, c1, and so on. A
    /// constant's type is a scalar type, or map(varchar, varchar) for kHints.
    /// Either may use the signature's type variables.
    velox::exec::TypeSignature type;

    /// A constant only: the argument may be NULL.
    bool nullable{false};

    /// A constant only: the value a call that omits the argument passes.
    std::optional<velox::Variant> defaultValue;
  };

  /// Builds a signature, as velox::exec::FunctionSignatureBuilder builds a
  /// scalar function's.
  class Builder {
   public:
    Builder& typeVariable(std::string_view name);

    Builder& knownTypeVariable(std::string_view name);

    Builder& comparableTypeVariable(std::string_view name);

    Builder& orderableTypeVariable(std::string_view name);

    Builder& integerVariable(
        std::string_view name,
        std::optional<std::string> constraint);

    /// Adds a table parameter. 'type' is a row of the columns the function
    /// receives (see Parameter::type).
    Builder& table(std::string_view name, std::string_view type);

    /// Adds a constant parameter that must not be NULL. A call that omits it
    /// passes 'defaultValue', or fails without one.
    Builder& constant(
        std::string_view name,
        std::string_view type,
        std::optional<velox::Variant> defaultValue = std::nullopt);

    /// Adds a constant parameter that may be NULL. A call that omits it passes
    /// 'defaultValue', or fails without one.
    Builder& nullableConstant(
        std::string_view name,
        std::string_view type,
        std::optional<velox::Variant> defaultValue = std::nullopt);

    /// Adds the kHints parameter, which accepts any hint name.
    Builder& withHints();

    /// Adds the kHints parameter, which accepts only 'names'.
    Builder& withHints(std::vector<std::string> names);

    /// Sets the relation the function returns (see outputType()).
    Builder& outputType(std::string_view type);

    /// Throws a user error if no output type was set.
    TableFunctionSignature build();

   private:
    // Holds the variables, under Velox's rules for them.
    velox::exec::FunctionSignatureBuilder variables_;
    std::vector<Parameter> parameters_;
    std::optional<velox::exec::TypeSignature> outputType_;
    // The names the kHints parameter accepts, or std::nullopt for any.
    std::optional<std::vector<std::string>> hintNames_;
  };

  /// @param variables The type and integer variables the parameter and
  /// output types use, by name.
  /// @param outputType The columns the call returns, a row of named fields.
  /// The names are the columns' default names; a caller renames them as it
  /// renames any relation's.
  /// @param hintNames The hints the kHints parameter accepts, or std::nullopt
  /// for any.
  ///
  /// Throws a user error unless:
  ///  - Parameter names are unique and not empty.
  ///  - Each variable appears in some parameter's type.
  ///  - A table's type is a row whose fields are all named or all unnamed.
  ///  - Only constants are nullable or have a default; a default is NULL only
  ///    for a nullable constant.
  ///  - A default is a value of its parameter's type. When that type uses a
  ///    variable, the default has its value's own type.
  ///  - The output type is a row of named fields.
  ///  - A kHints parameter is a non-nullable map(varchar, varchar) constant
  ///    whose default is an empty map.
  ///  - 'hintNames', if set, are unique and not empty, and there is a kHints
  ///    parameter.
  TableFunctionSignature(
      std::unordered_map<std::string, velox::exec::SignatureVariable> variables,
      std::vector<Parameter> parameters,
      velox::exec::TypeSignature outputType,
      std::optional<std::vector<std::string>> hintNames);

  const std::vector<Parameter>& parameters() const {
    return parameters_;
  }

  const velox::exec::TypeSignature& outputType() const {
    return outputType_;
  }

  /// True if the signature has a kHints parameter.
  bool hasHints() const {
    return hasHints_;
  }

  /// True if the kHints parameter accepts 'name'. Requires hasHints().
  bool acceptsHint(std::string_view name) const;

  /// The parameters as a scalar function's arguments, which a call's argument
  /// types bind to: a table as a row, a constant as a constant argument. Its
  /// return type is the output type.
  const velox::exec::FunctionSignature& argumentSignature() const {
    return *argumentSignature_;
  }

  /// Tables and the output print as table(...). For example, "(edges table(src
  /// T, dst T), max_iterations integer, bidirectional boolean = false) ->
  /// table(vertex_id T, component_id T)".
  std::string toString() const;

 private:
  const std::vector<Parameter> parameters_;
  const velox::exec::TypeSignature outputType_;
  // The names the kHints parameter accepts, or std::nullopt for any.
  const std::optional<std::vector<std::string>> hintNames_;
  const bool hasHints_;
  const velox::exec::FunctionSignaturePtr argumentSignature_;
};

struct TableFunction;

/// The arguments of one call of a table function, bound to the function's
/// parameters and coerced to their types. A function's expander reads them
/// through it. PlanBuilder::tableFunction() creates one per call.
///
/// Arguments bind as in a SQL call: positional ones first, in parameter order,
/// then named ones, by name. A parameter the call omits takes its default.
/// Types bind as a Velox scalar function's do, with the context's coercer: a
/// table binds as a row of the columns its parameter declares. Of a function's
/// signatures, the call binds to the one its arguments match at the lowest
/// coercion cost.
class TableFunctionArguments {
 public:
  /// @param context The context of the caller's plan, which the function's
  /// plans share, so that ids are unique within the query. It may resolve
  /// columns either way; the function's plans resolve them by name.
  ///
  /// Throws a user error if an argument is positional after a named one, binds
  /// a parameter already bound, names no parameter, or is a table for a
  /// constant or the reverse; if a parameter without a default is missing; if
  /// a constant is NULL but not nullable; if a hint is NULL or not one the
  /// signature accepts; or if the argument types do not bind to the
  /// signature. With several signatures, throws a user error if the arguments
  /// match none of them, or more than one at the lowest cost.
  TableFunctionArguments(
      const TableFunction& function,
      PlanBuilder::Context context,
      TableFunctionCall call);

  /// Returns the function's plan for this call, which resolves columns by
  /// name. Fails if the plan's columns are not exactly the signature's output
  /// columns, by name and type, in order.
  PlanBuilder expand() const;

  /// Returns a new plan of a table argument, with exactly its parameter's
  /// columns, coerced to their bound types, that resolves columns by name.
  /// Call it once per subtree of the plan that reads the argument.
  PlanBuilder table(std::string_view name) const;

  /// Returns a constant argument, the call's or the default, as a literal of
  /// its bound type. Not NULL unless the parameter is nullable.
  const ExprApi& constant(std::string_view name) const;

  /// Returns the constant argument 'name' if the signature the call bound to
  /// has it, and 'otherwise' if not. A function with several signatures, not
  /// all of which have the parameter, reads it this way. For example,
  /// sequence(stop) and sequence(start, stop) read
  /// constant("start", Lit(int64_t{1})).
  ExprApi constant(std::string_view name, const ExprApi& otherwise) const;

  /// Returns the value of hint 'name', or std::nullopt if the call does not
  /// pass it. Fails unless the signature the call bound to accepts the hint.
  std::optional<std::string> hint(std::string_view name) const;

  /// Returns the value of hint 'name', or 'otherwise' if the call does not
  /// pass it. Fails unless the signature the call bound to accepts the hint.
  std::string hint(std::string_view name, std::string_view otherwise) const;

  /// Returns the value of hint 'name', 'true' or 'false', as a bool, or
  /// 'otherwise' if the call does not pass it. Throws a user error if the
  /// value is neither. Fails unless the signature the call bound to accepts
  /// the hint.
  bool boolHint(std::string_view name, bool otherwise) const;

  /// Returns an empty builder over the call's context that resolves columns by
  /// name, to start a plan from something other than a table argument.
  PlanBuilder newPlan() const;

  /// True if the signature the call bound to has a parameter 'name'. A
  /// function with several signatures reads it to tell which one the call
  /// bound to.
  bool has(std::string_view name) const;

 private:
  // A table argument with the row its columns bind to.
  struct BoundTable {
    TableFunctionCall::Argument::TablePlanner planner;
    // Owned by 'function_'.
    const TableFunctionSignature::Parameter* parameter{nullptr};
    velox::RowTypePtr type;
    // The plan made to find the argument's column types, which the first read
    // takes, so that the call plans the argument no more often than it reads
    // it.
    mutable std::optional<PlanBuilder> firstPlan;
  };

  // The name the call used, for errors.
  const std::string name_;
  const TableFunction& function_;
  // The caller's context, resolving columns by name.
  PlanBuilder::Context context_;
  // By parameter name, which 'function_' owns.
  folly::F14FastMap<std::string_view, BoundTable> tables_;
  folly::F14FastMap<std::string_view, ExprApi> constants_;
  // The signature the call bound to, which 'function_' owns.
  const TableFunctionSignature* signature_{nullptr};
  // The call's hints, by name.
  folly::F14FastMap<std::string, std::string> hints_;
  // The signature's output type, with its variables bound.
  velox::RowTypePtr outputType_;
};

/// A function that a query calls like a table: the arguments it accepts and
/// the relation it returns, in one or more signatures, how it expands into a
/// logical plan, and who owns it. The optimizer plans the expansion with the
/// rest of the query; an iterative algorithm expands into a loop, as a
/// FixedPointNode.
struct TableFunction {
  /// Builds the function's plan for one call. The builders the arguments hand
  /// out resolve columns by name, whichever way the caller's plan resolves
  /// them. The plan must return exactly the signature's output columns, by
  /// name and type, in order.
  using Expander =
      std::function<PlanBuilder(const TableFunctionArguments& arguments)>;

  struct Metadata {
    /// The team that owns the function, for attribution in logs and errors.
    std::string owner;
  };

  /// The ways to call the function, as a Velox scalar function's signatures
  /// are. A call binds to one of them (see TableFunctionArguments).
  std::vector<TableFunctionSignature> signatures;

  /// Builds the plan of a call bound to any of the signatures.
  Expander expand;

  Metadata metadata;
};

/// Table functions by name. Filled before it is shared; find() is then safe to
/// call from any thread.
class TableFunctionRegistry {
 public:
  /// Registers 'function' under 'name'. Returns false if 'name' is taken.
  /// Throws a user error if 'function' has no signature, no expander or names
  /// no owner.
  bool registerFunction(std::string_view name, TableFunction function);

  /// Registers 'function' under each of 'aliases'. Registers none and returns
  /// false if any is taken. Throws a user error if 'aliases' is empty or
  /// repeats one, or if 'function' has no signature, no expander or names no
  /// owner.
  bool registerFunction(
      const std::vector<std::string>& aliases,
      TableFunction function);

  /// Returns nullptr for an unknown name.
  const TableFunction* find(std::string_view name) const;

  /// Returns the names functions are registered under, aliases included, in
  /// no particular order.
  std::vector<std::string> names() const;

 private:
  folly::F14FastMap<std::string, std::shared_ptr<const TableFunction>>
      functions_;
};

} // namespace facebook::axiom::logical_plan

AXIOM_EMBEDDED_ENUM_FORMATTER(
    facebook::axiom::logical_plan::TableFunctionSignature::Parameter,
    Kind);

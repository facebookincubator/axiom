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
#include "axiom/logical_plan/PlanBuilder.h"
#include <fmt/ranges.h>
#include <velox/common/base/Exceptions.h>
#include <numeric>
#include <vector>
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/logical_plan/NameMappings.h"
#include "axiom/logical_plan/TableFunction.h"
#include "velox/expression/FunctionSignature.h"
#include "velox/type/TypeCoercer.h"

namespace facebook::axiom::logical_plan {

namespace {

// Returns 'argument', the argument at 'index' of a call of 'functionName',
// folded to a literal.
ExprApi foldArgument(
    const ExprResolver& resolver,
    std::string_view functionName,
    const TableFunctionCall::Argument& argument,
    size_t index) {
  const auto label = argument.name.value_or(fmt::format("#{}", index + 1));
  const auto folded = resolver.resolveScalarTypes(
      std::get<ExprApi>(argument.value).expr(),
      [&](const auto& /*alias*/, const auto& name) -> ExprPtr {
        VELOX_USER_FAIL(
            "Argument must not read a column: {}({}): {}",
            functionName,
            label,
            name);
      });
  VELOX_USER_CHECK(
      folded->isConstant(),
      "Argument must fold to a constant: {}({}): {}",
      functionName,
      label,
      folded->toString());
  return Lit(*folded->as<ConstantExpr>()->value(), folded->type());
}

} // namespace

PlanBuilder& PlanBuilder::tableFunction(TableFunctionCall call) {
  VELOX_USER_CHECK_NULL(node_, "Table function call must be the leaf node");
  VELOX_USER_CHECK_NOT_NULL(
      context_.tableFunctions,
      "Table function calls are not supported: {}",
      call.name);
  VELOX_CHECK_NOT_NULL(
      context_.constantEvaluator,
      "Table function calls require a constant evaluator: {}",
      call.name);

  const auto* function = context_.tableFunctions->find(call.name);
  VELOX_USER_CHECK_NOT_NULL(
      function, "Table function not found: {}", call.name);

  for (size_t i = 0; i < call.arguments.size(); ++i) {
    auto& argument = call.arguments[i];
    if (std::holds_alternative<ExprApi>(argument.value)) {
      argument.value = foldArgument(resolver_, call.name, argument, i);
    }
  }

  const auto plan =
      TableFunctionArguments(*function, context_, std::move(call)).expand();
  node_ = plan.node_;
  outputMapping_ = plan.outputMapping_;
  return *this;
}

PlanBuilder& PlanBuilder::values(
    const velox::RowTypePtr& rowType,
    std::vector<velox::Variant> rows) {
  VELOX_USER_CHECK_NULL(node_, "Values node must be the leaf node");

  outputMapping_ = std::make_shared<NameMappings>();

  const auto numColumns = rowType->size();
  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);
  for (const auto& name : rowType->names()) {
    outputNames.push_back(newName(name));
    outputMapping_->add(name, outputNames.back());
  }

  node_ = std::make_shared<ValuesNode>(
      nextId(),
      ROW(std::move(outputNames), rowType->children()),
      std::move(rows));

  return *this;
}

PlanBuilder& PlanBuilder::values(
    const std::vector<velox::RowVectorPtr>& values) {
  VELOX_USER_CHECK_NULL(node_, "Values node must be the leaf node");

  outputMapping_ = std::make_shared<NameMappings>();

  auto rowType = values.empty() ? velox::ROW({}) : values.front()->rowType();
  const auto numColumns = rowType->size();
  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);
  for (const auto& name : rowType->names()) {
    outputNames.push_back(newName(name));
    outputMapping_->add(name, outputNames.back());
  }
  rowType = ROW(std::move(outputNames), rowType->children());

  std::vector<velox::RowVectorPtr> newValues;
  newValues.reserve(values.size());
  for (const auto& value : values) {
    VELOX_USER_CHECK_NOT_NULL(value);
    VELOX_USER_CHECK(
        value->rowType()->equivalent(*rowType),
        "All values must have the equilent type: {} vs. {}",
        value->rowType()->toString(),
        rowType->toString());
    auto newValue = std::make_shared<velox::RowVector>(
        value->pool(),
        rowType,
        value->nulls(),
        static_cast<size_t>(value->size()),
        value->children(),
        value->getNullCount());
    newValues.emplace_back(std::move(newValue));
  }

  node_ = std::make_shared<ValuesNode>(nextId(), std::move(newValues));

  return *this;
}

namespace {

// Name hint for a column without a name.
const std::string kExprHint{"expr"};

ExprPtr makeInputRef(const velox::TypePtr& type, const std::string& name) {
  return std::make_shared<InputReferenceExpr>(type, name);
}

// Passes input column 'id' of 'type' through to a projection's 'outputNames'
// and 'exprs', with its names and user name from 'inputMapping'.
void passThrough(
    const std::string& id,
    const velox::TypePtr& type,
    const NameMappings& inputMapping,
    std::vector<std::string>& outputNames,
    std::vector<ExprPtr>& exprs,
    NameMappings& outputMapping) {
  outputNames.push_back(id);
  exprs.push_back(makeInputRef(type, id));
  for (const auto& name : inputMapping.reverseLookup(id)) {
    outputMapping.add(name, id);
  }
  outputMapping.copyUserName(id, inputMapping);
}

// Creates an InputRef for the given column, casting to targetType if it
// differs from the column's actual type.
ExprPtr makeCoercedRef(
    const velox::TypePtr& columnType,
    const std::string& name,
    const velox::TypePtr& targetType) {
  auto ref = makeInputRef(columnType, name);
  if (targetType != nullptr && *columnType != *targetType) {
    return std::make_shared<SpecialFormExpr>(
        targetType, SpecialForm::kCast, std::move(ref));
  }
  return ref;
}

std::vector<velox::TypePtr> toTypes(const std::vector<ExprPtr>& exprs) {
  std::vector<velox::TypePtr> types;
  types.reserve(exprs.size());
  for (auto& expr : exprs) {
    types.push_back(expr->type());
  }

  return types;
}
} // namespace

PlanBuilder& PlanBuilder::addValues(
    const std::vector<std::string>* names,
    const std::vector<std::vector<ExprApi>>& values) {
  VELOX_USER_CHECK_NULL(node_, "Values node must be the leaf node");

  if (values.empty()) {
    node_ = std::make_shared<ValuesNode>(nextId(), ValuesNode::Vectors{});
    return *this;
  }

  const auto numColumns =
      names != nullptr ? names->size() : values.front().size();
  const auto numRows = values.size();

  std::vector<std::vector<ExprPtr>> exprs;
  exprs.reserve(numRows);
  for (const auto& row : values) {
    VELOX_USER_CHECK_EQ(numColumns, row.size());

    std::vector<ExprPtr> valueExprs;
    valueExprs.reserve(numColumns);
    for (const auto& expr : row) {
      valueExprs.emplace_back(resolveScalarTypes(expr.expr()));
    }

    exprs.emplace_back(std::move(valueExprs));
  }

  auto types = toTypes(exprs.front());

  outputMapping_ = std::make_shared<NameMappings>();

  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);
  for (auto i = 0; i < numColumns; ++i) {
    if (names != nullptr) {
      outputNames.push_back(newName(names->at(i)));
      outputMapping_->add(names->at(i), outputNames.back());
    } else {
      outputNames.push_back(newName(kExprHint));
    }
  }

  if (context_.coercer != nullptr) {
    for (auto i = 1; i < numRows; ++i) {
      for (auto j = 0; j < numColumns; ++j) {
        const auto& colType = exprs[i][j]->type();
        if (types[j]->equivalent(*colType)) {
          continue;
        }

        auto common = context_.coercer->leastCommonSuperType(types[j], colType);
        VELOX_USER_CHECK_NOT_NULL(
            common,
            "Incompatible types in VALUES row {}, column {}: expected {}, got {}",
            i + 1,
            j + 1,
            types[j]->toString(),
            colType->toString());
        types[j] = common;
      }
    }

    // Coerce expressions whose type differs from the resolved column type.
    for (auto& row : exprs) {
      for (auto j = 0; j < numColumns; ++j) {
        if (!row[j]->type()->equivalent(*types[j])) {
          row[j] = resolver_.coerce(row[j], types[j]);
        }
      }
    }
  }

  node_ = std::make_shared<ValuesNode>(
      nextId(),
      ROW(std::move(outputNames), std::move(types)),
      std::move(exprs));

  return *this;
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& tableName,
    bool includeHiddenColumns) {
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  VELOX_USER_CHECK(context_.defaultSchema.has_value());
  return tableScan(
      context_.defaultConnectorId.value(),
      context_.defaultSchema.value(),
      tableName,
      includeHiddenColumns);
}

std::shared_ptr<connector::ConnectorMetadata> PlanBuilder::findMetadata(
    const std::string& connectorId) const {
  VELOX_USER_CHECK_NOT_NULL(
      context_.connectorContext,
      "PlanBuilder::Context::connectorContext is required to look up tables: {}",
      connectorId);
  return context_.connectorContext->metadataRegistry().get(connectorId);
}

PlanBuilder& PlanBuilder::from(const std::vector<std::string>& tableNames) {
  VELOX_USER_CHECK_NULL(node_, "Table scan node must be the leaf node");
  VELOX_USER_CHECK(!tableNames.empty());

  tableScan(tableNames.front());

  for (auto i = 1; i < tableNames.size(); ++i) {
    crossJoin(newPlan().tableScan(tableNames.at(i)));
  }

  return *this;
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& connectorId,
    const std::string& schemaName,
    const std::string& tableName,
    bool includeHiddenColumns) {
  VELOX_USER_CHECK_NULL(node_, "Table scan node must be the leaf node");

  SchemaTableName schemaTableName{schemaName, tableName};
  auto metadata = findMetadata(connectorId);
  auto table = metadata->findTable(schemaTableName);
  VELOX_USER_CHECK_NOT_NULL(
      table, "Table not found: {}", schemaTableName.toString());

  // Table::type() returns visible columns only.
  // Table::allColumns() returns all columns, including hidden ones.
  const auto& schema = table->type();
  const auto& allColumns = table->allColumns();

  const auto numColumns =
      includeHiddenColumns ? allColumns.size() : schema->size();

  std::vector<velox::TypePtr> columnTypes;
  columnTypes.reserve(numColumns);

  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);

  std::vector<std::string> originalNames;
  originalNames.reserve(numColumns);

  outputMapping_ = std::make_shared<NameMappings>();

  auto addColumn = [&](const auto& name, const auto& type) {
    columnTypes.push_back(type);

    originalNames.push_back(name);
    outputNames.push_back(newName(name));
    outputMapping_->add(
        context_.identifierCanonicalizer
            ? context_.identifierCanonicalizer(name)
            : name,
        outputNames.back());
  };

  for (auto i = 0; i < schema->size(); ++i) {
    addColumn(schema->nameOf(i), schema->childAt(i));
  }

  if (includeHiddenColumns) {
    for (const auto* column : allColumns) {
      if (column->hidden()) {
        addColumn(column->name(), column->type());
        outputMapping_->markHidden(outputNames.back());
      }
    }
  }

  node_ = std::make_shared<TableScanNode>(
      nextId(),
      ROW(std::move(outputNames), std::move(columnTypes)),
      connectorId,
      schemaTableName,
      std::move(originalNames));

  return *this;
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& schemaName,
    const std::string& tableName,
    bool includeHiddenColumns) {
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  return tableScan(
      context_.defaultConnectorId.value(),
      schemaName,
      tableName,
      includeHiddenColumns);
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& tableName,
    const std::vector<std::string>& columnNames) {
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  VELOX_USER_CHECK(context_.defaultSchema.has_value());
  return tableScan(
      context_.defaultConnectorId.value(),
      context_.defaultSchema.value(),
      tableName,
      columnNames);
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& schemaName,
    const std::string& tableName,
    const std::vector<std::string>& columnNames) {
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  return tableScan(
      context_.defaultConnectorId.value(), schemaName, tableName, columnNames);
}

PlanBuilder& PlanBuilder::tableScan(
    const std::string& connectorId,
    const std::string& schemaName,
    const std::string& tableName,
    const std::vector<std::string>& columnNames) {
  VELOX_USER_CHECK_NULL(node_, "Table scan node must be the leaf node");

  SchemaTableName schemaTableName{schemaName, tableName};
  auto metadata = findMetadata(connectorId);
  auto table = metadata->findTable(schemaTableName);
  VELOX_USER_CHECK_NOT_NULL(
      table, "Table not found: {}", schemaTableName.toString());
  const auto& schema = table->type();

  const auto numColumns = columnNames.size();

  std::vector<velox::TypePtr> columnTypes;
  columnTypes.reserve(numColumns);

  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);

  outputMapping_ = std::make_shared<NameMappings>();

  for (const auto& name : columnNames) {
    columnTypes.push_back(schema->findChild(name));

    outputNames.push_back(newName(name));
    outputMapping_->add(name, outputNames.back());
  }

  node_ = std::make_shared<TableScanNode>(
      nextId(),
      ROW(outputNames, columnTypes),
      connectorId,
      schemaTableName,
      columnNames);

  return *this;
}

PlanBuilder& PlanBuilder::dropHiddenColumns() {
  const auto& inputType = node_->outputType();
  std::vector<size_t> positions;
  positions.reserve(inputType->size());
  for (size_t i = 0; i < inputType->size(); ++i) {
    if (!outputMapping_->isHidden(inputType->nameOf(i))) {
      positions.push_back(i);
    }
  }

  if (positions.size() == inputType->size()) {
    return *this;
  }
  return keepColumns(positions);
}

PlanBuilder& PlanBuilder::keepColumns(const std::vector<size_t>& positions) {
  VELOX_USER_CHECK_NOT_NULL(node_);
  const auto& inputType = node_->outputType();

  std::vector<std::string> outputNames;
  outputNames.reserve(positions.size());

  std::vector<ExprPtr> exprs;
  exprs.reserve(positions.size());

  auto newOutputMapping = std::make_shared<NameMappings>();

  for (const auto position : positions) {
    VELOX_USER_CHECK_LT(position, inputType->size());
    const auto& id = inputType->nameOf(position);
    VELOX_USER_CHECK(
        std::find(outputNames.begin(), outputNames.end(), id) ==
            outputNames.end(),
        "Duplicate column position: {}",
        position);

    passThrough(
        id,
        inputType->childAt(position),
        *outputMapping_,
        outputNames,
        exprs,
        *newOutputMapping);
  }

  node_ = std::make_shared<ProjectNode>(
      nextId(), std::move(node_), std::move(outputNames), std::move(exprs));

  newOutputMapping->copyAmbiguousNames(*outputMapping_);
  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);

  return *this;
}

PlanBuilder& PlanBuilder::filter(const std::string& predicate) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Filter node cannot be a leaf node");

  auto untypedExpr = context_.sqlParser->parseExpr(predicate);
  return filter(untypedExpr);
}

PlanBuilder& PlanBuilder::filter(const ExprApi& predicate) {
  auto expr = resolver_.coerceToBoolean(
      resolveScalarTypes(predicate.expr()), "Filter predicate");

  node_ = std::make_shared<FilterNode>(nextId(), node_, std::move(expr));

  return *this;
}

std::vector<ExprApi> PlanBuilder::parse(const std::vector<std::string>& exprs) {
  std::vector<ExprApi> untypedExprs;
  untypedExprs.reserve(exprs.size());
  for (const auto& sql : exprs) {
    untypedExprs.emplace_back(context_.sqlParser->parseScalarOrWindowExpr(sql));
  }
  return untypedExprs;
}

namespace {

std::optional<std::string> pickName(
    const std::vector<NameMappings::QualifiedName>& names) {
  if (names.empty()) {
    return std::nullopt;
  }

  // Prefer non-aliased name.
  for (const auto& name : names) {
    if (!name.alias.has_value()) {
      return name.name;
    }
  }

  return names.front().name;
}

// Tracks duplicate names and adds mappings accordingly. When allowDuplicates is
// true, a name that appears more than once names several columns: it is marked
// ambiguous and gets no mapping.
class NameTracker {
 public:
  NameTracker(bool allowDuplicates, NameMappings& mappings)
      : allowDuplicates_{allowDuplicates}, mappings_{mappings} {}

  void track(const std::vector<ExprApi>& expressions) {
    for (const auto& expr : expressions) {
      track(expr.name().value_or(""));
    }
  }

  // Tracks a single name for duplicate detection.
  void track(const std::string& name) {
    if (allowDuplicates_ && !name.empty() && !seen_.insert(name).second) {
      mappings_.markAmbiguous({.alias = std::nullopt, .name = name});
    }
  }

  // Adds a mapping from unqualified 'name' to 'id'. Skips duplicates if
  // allowDuplicates is set.
  void add(const std::string& name, const std::string& id) {
    if (isDuplicate(name)) {
      return;
    }
    mappings_.add(name, id);
  }

  // Adds a mapping from qualified 'name' (with optional alias) to 'id'. Skips
  // duplicates if allowDuplicates is set.
  void add(const NameMappings::QualifiedName& name, const std::string& id) {
    if (!name.alias.has_value()) {
      if (isDuplicate(name.name)) {
        return;
      }
      mappings_.add(name, id);
      return;
    }
    addQualified(name, id);
  }

  // Adds mappings from unqualified 'name', and from 'relationAlias.name' when
  // 'relationAlias' is set, to 'id'. If the name is a duplicate, skips the
  // unqualified mapping but stores a user name so the OutputNode can map the
  // ID back to the name. If the ID differs from the name (e.g. due to
  // deduplication), also stores a user name.
  void addNamed(
      const std::string& name,
      const std::string& id,
      const std::optional<std::string>& relationAlias) {
    if (isDuplicate(name)) {
      if (relationAlias.has_value()) {
        addQualified(
            NameMappings::QualifiedName{.alias = relationAlias, .name = name},
            id);
      }
      mappings_.addUserName(id, name);
      return;
    }
    addWithAlias(name, id, relationAlias);
    if (id != name) {
      mappings_.addUserName(id, name);
    }
  }

 private:
  // Returns true if 'name' is a duplicate and should be skipped.
  bool isDuplicate(const std::string& name) const {
    return mappings_.isAmbiguous({.alias = std::nullopt, .name = name});
  }

  // Adds a qualified 'name', which must carry an alias. A base name repeated
  // under different aliases stays resolvable through each alias; one alias.name
  // bound to two columns resolves to neither. Re-adding the column already
  // named is a no-op.
  void addQualified(
      const NameMappings::QualifiedName& name,
      const std::string& id) {
    VELOX_CHECK(name.alias.has_value());
    const std::optional<std::string> existing =
        mappings_.lookup(name.alias.value(), name.name);
    if (existing.has_value()) {
      if (existing.value() != id) {
        mappings_.markAmbiguous(name);
      }
      return;
    }
    mappings_.add(name, id);
  }

  // Adds mappings from both unqualified 'name' and qualified 'alias.name' to
  // 'id'. Does not check for duplicates.
  void addWithAlias(
      const std::string& name,
      const std::string& id,
      const std::optional<std::string>& alias) {
    mappings_.add(name, id);
    if (alias.has_value()) {
      addQualified(
          NameMappings::QualifiedName{.alias = alias, .name = name}, id);
    }
  }

  bool allowDuplicates_;
  NameMappings& mappings_;
  std::unordered_set<std::string> seen_;
};

} // namespace

void PlanBuilder::resolveProjections(
    const std::vector<ExprApi>& projections,
    std::vector<std::string>& outputNames,
    std::vector<ExprPtr>& exprs,
    NameMappings& mappings) {
  // 'with' passes the input's columns through before this runs, so they are
  // already in 'outputNames' and 'mappings'. A projection that reads one of
  // them adds a copy, and a name one of them already carries is a duplicate.
  std::unordered_set<std::string> seenColumnIds{
      outputNames.begin(), outputNames.end()};
  NameTracker nameTracker(allowAmbiguousOutputNames_, mappings);
  for (const auto& [id, name] : mappings.uniqueNames()) {
    nameTracker.track(name);
  }

  // Track all projection names for duplicate detection. For identity
  // projections without explicit aliases (e.g. Col("x") from SELECT *),
  // track the resolved column name so collisions with explicit aliases
  // (e.g. 'foo' as x) are detected.
  for (const auto& projection : projections) {
    const auto& alias = projection.name();
    if (alias.has_value()) {
      nameTracker.track(alias.value());
    } else if (
        allowAmbiguousOutputNames_ &&
        projection.expr()->is(velox::core::IExpr::Kind::kFieldAccess)) {
      const auto& fieldName =
          projection.expr()->as<velox::core::FieldAccessExpr>()->name();
      nameTracker.track(fieldName);
    }
  }

  for (const auto& projection : projections) {
    ExprPtr expr;
    if (projection.expr()->is(velox::core::IExpr::Kind::kWindow)) {
      expr = resolveWindowTypes(
          *projection.expr()->as<velox::core::WindowCallExpr>());
    } else {
      expr = resolveScalarTypes(projection.expr());
    }

    const auto& alias = projection.name();

    // Empty alias: generate a unique physical name using column name or "expr"
    // as hint.
    if (alias.has_value() && alias.value().empty()) {
      VELOX_USER_CHECK(
          allowAmbiguousOutputNames_, "Empty column alias is not allowed");
      auto hint = expr->isInputReference()
          ? expr->as<InputReferenceExpr>()->name()
          : kExprHint;
      outputNames.push_back(newName(hint));
      mappings.addUserName(outputNames.back(), "");
      exprs.push_back(std::move(expr));
      continue;
    }

    const auto* inputReference =
        expr->isInputReference() ? expr->as<InputReferenceExpr>() : nullptr;
    const bool readsLocalInput = inputReference != nullptr &&
        node_->outputType()->containsChild(inputReference->name());

    // The names the input has for the column this projection passes through.
    const auto inputNames = inputReference != nullptr
        ? outputMapping_->reverseLookup(inputReference->name())
        : std::vector<NameMappings::QualifiedName>{};

    // A column reference carries the column's unqualified name as an alias, so
    // the alias alone does not say whether the user renamed the column or just
    // referred to it: `p.x` and `x` both alias "x". An alias the input already
    // uses for the column is a reference, and the column keeps all of the
    // input's names for it, including the qualified one an expression above
    // this node may use. Any other alias renames, and replaces them.
    const bool renames =
        alias.has_value() &&
        std::none_of(
            inputNames.begin(), inputNames.end(), [&](const auto& name) {
              return name.name == alias.value();
            });

    // By ID, a reference that does not rename keeps the column.
    if (readsLocalInput &&
        (context_.columnsById
             ? !renames
             : !alias.has_value() || alias.value() == inputReference->name())) {
      // Identity projection without rename.
      const auto& id = inputReference->name();
      if (seenColumnIds.emplace(id).second) {
        outputNames.push_back(id);
        if (renames) {
          nameTracker.add(alias.value(), outputNames.back());
        } else {
          for (const auto& name : inputNames) {
            nameTracker.add(name, outputNames.back());
          }
          // An alias the input has only qualified, because the unqualified
          // name was ambiguous there, names the column unqualified here.
          if (context_.columnsById && alias.has_value() &&
              std::none_of(
                  inputNames.begin(), inputNames.end(), [&](const auto& name) {
                    return !name.alias.has_value() && name.name == *alias;
                  })) {
            nameTracker.add(alias.value(), outputNames.back());
          }
        }
        // TODO: An explicit alias on an identity projection does not
        // override a userName the source has, so the pre-alias name may
        // surface in the output schema.
        if (context_.columnsById && alias.has_value() && id != *alias &&
            outputMapping_->userName(id) == nullptr) {
          mappings.addUserName(id, *alias);
        } else {
          mappings.copyUserName(id, *outputMapping_);
        }
      } else {
        outputNames.push_back(newName(id));
        // Store user name for the duplicate identity so the OutputNode
        // can map the disambiguated physical name back to the original.
        if (auto userName = outputMapping_->userName(id)) {
          mappings.addUserName(outputNames.back(), *userName);
        } else if (auto name = pickName(outputMapping_->reverseLookup(id))) {
          mappings.addUserName(outputNames.back(), *name);
        }
      }
    } else if (alias.has_value()) {
      outputNames.push_back(newName(alias.value()));

      nameTracker.addNamed(
          alias.value(), outputNames.back(), /*relationAlias=*/std::nullopt);

      if (!renames) {
        // The alias restates one of the input's names for the column, so the
        // qualified ones keep naming it too.
        for (const auto& name : inputNames) {
          if (name.alias.has_value()) {
            nameTracker.add(name, outputNames.back());
          }
        }
      }
    } else {
      outputNames.push_back(newName(kExprHint));
    }

    exprs.push_back(std::move(expr));
  }
}

namespace {

// Appends the hidden columns of 'inputType' to a projection's 'outputNames',
// 'exprs' and 'outputMapping', as projectWithHiddenColumns describes.
void appendHiddenColumns(
    const velox::RowType& inputType,
    const NameMappings& inputMapping,
    std::vector<std::string>& outputNames,
    std::vector<ExprPtr>& exprs,
    NameMappings& outputMapping) {
  for (size_t i = 0; i < inputType.size(); ++i) {
    const auto& id = inputType.nameOf(i);
    if (!inputMapping.isHidden(id) ||
        std::ranges::find(outputNames, id) != outputNames.end()) {
      continue;
    }
    const auto names = inputMapping.reverseLookup(id);
    if (names.empty() || std::ranges::any_of(names, [&](const auto& name) {
          return outputMapping.contains(name) ||
              outputMapping.contains({std::nullopt, name.name});
        })) {
      continue;
    }
    passThrough(
        id,
        inputType.childAt(i),
        inputMapping,
        outputNames,
        exprs,
        outputMapping);
    outputMapping.markHidden(id);
  }
}

} // namespace

PlanBuilder& PlanBuilder::project(const std::vector<ExprApi>& projections) {
  return addProject(projections, /*keepHiddenColumns=*/false);
}

PlanBuilder& PlanBuilder::projectWithHiddenColumns(
    const std::vector<ExprApi>& projections) {
  return addProject(projections, /*keepHiddenColumns=*/true);
}

PlanBuilder& PlanBuilder::addProject(
    const std::vector<ExprApi>& projections,
    bool keepHiddenColumns) {
  if (!node_) {
    values(velox::ROW({}), {velox::Variant::row({})});
  }

  std::vector<std::string> outputNames;
  outputNames.reserve(projections.size());

  std::vector<ExprPtr> exprs;
  exprs.reserve(projections.size());

  auto newOutputMapping = std::make_shared<NameMappings>();

  resolveProjections(projections, outputNames, exprs, *newOutputMapping);

  if (keepHiddenColumns) {
    appendHiddenColumns(
        *node_->outputType(),
        *outputMapping_,
        outputNames,
        exprs,
        *newOutputMapping);
  }

  node_ = std::make_shared<ProjectNode>(
      nextId(), std::move(node_), std::move(outputNames), std::move(exprs));

  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);

  return *this;
}

PlanBuilder& PlanBuilder::with(const std::vector<ExprApi>& projections) {
  if (!node_) {
    values(velox::ROW({}), {velox::Variant::row({})});
  }

  std::vector<std::string> outputNames;
  outputNames.reserve(projections.size());

  std::vector<ExprPtr> exprs;
  exprs.reserve(projections.size());

  auto newOutputMapping = std::make_shared<NameMappings>();

  const auto& inputType = node_->outputType();

  for (size_t i = 0; i < inputType->size(); ++i) {
    passThrough(
        inputType->nameOf(i),
        inputType->childAt(i),
        *outputMapping_,
        outputNames,
        exprs,
        *newOutputMapping);
  }

  resolveProjections(projections, outputNames, exprs, *newOutputMapping);

  node_ = std::make_shared<ProjectNode>(
      nextId(), std::move(node_), std::move(outputNames), std::move(exprs));

  newOutputMapping->copyAmbiguousNames(*outputMapping_);
  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);

  return *this;
}

namespace {

// Parses SQL aggregate expressions into ExprApi objects and their options
// (FILTER, ORDER BY, DISTINCT).
void parseAggregates(
    velox::parse::SqlExpressionsParser& parser,
    const std::vector<std::string>& aggregates,
    std::vector<ExprApi>& parsedAggregates) {
  parsedAggregates.reserve(aggregates.size());
  for (const auto& sql : aggregates) {
    parsedAggregates.emplace_back(parser.parseAggregateExpr(sql));
  }
}

} // namespace

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);

  return aggregate(parse(groupingKeys), parsedAggregates);
}

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<ExprApi>& groupingKeys,
    const std::vector<ExprApi>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Aggregate node cannot be a leaf node");

  std::vector<std::string> outputNames;
  outputNames.reserve(groupingKeys.size() + aggregates.size());

  std::vector<ExprPtr> keyExprs;
  keyExprs.reserve(groupingKeys.size());

  auto newOutputMapping = std::make_shared<NameMappings>();

  resolveProjections(groupingKeys, outputNames, keyExprs, *newOutputMapping);

  std::vector<AggregateExprPtr> exprs;
  exprs.reserve(aggregates.size());

  resolveAggregates(aggregates, outputNames, exprs, *newOutputMapping);

  node_ = std::make_shared<AggregateNode>(
      nextId(),
      std::move(node_),
      std::move(keyExprs),
      std::vector<AggregateNode::GroupingSet>{},
      std::move(exprs),
      std::move(outputNames));

  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);

  return *this;
}

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<std::vector<ExprApi>>& groupingSets,
    const std::vector<ExprApi>& aggregates,
    const std::string& groupingSetIndexName) {
  // Extract unique grouping keys from all sets and build index mapping.
  std::vector<ExprApi> groupingKeys;
  velox::core::ExprMap<int32_t> exprToIndex;

  auto getOrAddKey = [&](const ExprApi& expr) -> int32_t {
    int32_t idx = static_cast<int32_t>(groupingKeys.size());
    auto [it, inserted] = exprToIndex.try_emplace(expr.expr(), idx);
    if (inserted) {
      groupingKeys.push_back(expr);
    }
    return it->second;
  };

  // Build index-based grouping sets.
  std::vector<std::vector<int32_t>> groupingSetsIndices;
  groupingSetsIndices.reserve(groupingSets.size());
  for (const auto& groupingSet : groupingSets) {
    std::vector<int32_t> indices;
    indices.reserve(groupingSet.size());
    for (const auto& expr : groupingSet) {
      indices.push_back(getOrAddKey(expr));
    }
    groupingSetsIndices.push_back(std::move(indices));
  }

  return aggregate(
      groupingKeys, groupingSetsIndices, aggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<std::vector<std::string>>& groupingSets,
    const std::vector<std::string>& aggregates,
    const std::string& groupingSetIndexName) {
  std::vector<std::vector<ExprApi>> exprGroupingSets;
  exprGroupingSets.reserve(groupingSets.size());
  for (const auto& groupingSet : groupingSets) {
    exprGroupingSets.push_back(parse(groupingSet));
  }

  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);

  return aggregate(exprGroupingSets, parsedAggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::vector<int32_t>>& groupingSets,
    const std::vector<std::string>& aggregates,
    const std::string& groupingSetIndexName) {
  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);

  return aggregate(
      parse(groupingKeys),
      groupingSets,
      parsedAggregates,
      groupingSetIndexName);
}

PlanBuilder& PlanBuilder::aggregate(
    const std::vector<ExprApi>& groupingKeys,
    const std::vector<std::vector<int32_t>>& groupingSets,
    const std::vector<ExprApi>& aggregates,
    const std::string& groupingSetIndexName) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Aggregate node cannot be a leaf node");

  VELOX_USER_CHECK(
      !groupingKeys.empty() || !aggregates.empty(),
      "Aggregation node must specify at least one aggregate or grouping key");

  const auto numKeys = static_cast<int32_t>(groupingKeys.size());
  for (const auto& groupingSet : groupingSets) {
    for (const auto index : groupingSet) {
      VELOX_USER_CHECK_LT(
          index, numKeys, "Grouping set index {} is out of bounds", index);
    }
  }

  velox::core::ExprMap<bool> seen;
  for (const auto& key : groupingKeys) {
    VELOX_USER_CHECK(
        seen.try_emplace(key.expr(), true).second, "Duplicate grouping key");
  }

  std::vector<std::string> outputNames;
  outputNames.reserve(groupingKeys.size() + aggregates.size() + 1);

  std::vector<ExprPtr> keyExprs;
  keyExprs.reserve(groupingKeys.size());

  auto newOutputMapping = std::make_shared<NameMappings>();

  resolveProjections(groupingKeys, outputNames, keyExprs, *newOutputMapping);

  std::vector<AggregateExprPtr> exprs;
  exprs.reserve(aggregates.size());

  resolveAggregates(aggregates, outputNames, exprs, *newOutputMapping);

  auto gidInternalName = newName(groupingSetIndexName);
  outputNames.push_back(gidInternalName);
  newOutputMapping->add(groupingSetIndexName, gidInternalName);

  // Grouping sets require a set index column to identify which grouping set
  // produced each row. Hidden from name resolution so it does not appear in
  // SELECT results.
  newOutputMapping->markHidden(gidInternalName);

  node_ = std::make_shared<AggregateNode>(
      nextId(),
      std::move(node_),
      std::move(keyExprs),
      groupingSets,
      std::move(exprs),
      std::move(outputNames));

  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);

  return *this;
}

void PlanBuilder::resolveAggregates(
    const std::vector<ExprApi>& aggregates,
    std::vector<std::string>& outputNames,
    std::vector<AggregateExprPtr>& exprs,
    NameMappings& mappings) {
  NameTracker tracker(allowAmbiguousOutputNames_, mappings);
  tracker.track(aggregates);

  for (size_t i = 0; i < aggregates.size(); ++i) {
    const auto& aggregate = aggregates[i];

    auto expr = resolveAggregateTypes(aggregate.expr());

    const auto& alias = aggregate.name();
    if (alias.has_value() && !alias->empty()) {
      outputNames.push_back(newName(*alias));
      tracker.addNamed(
          *alias, outputNames.back(), /*relationAlias=*/std::nullopt);
    } else {
      if (alias.has_value()) {
        VELOX_USER_CHECK(
            allowAmbiguousOutputNames_, "Empty column alias is not allowed");
      }

      // Derive the output name from the parse-time call name, canonicalized so
      // it reflects the source function rather than any internal name the
      // resolved expr may carry.
      const auto* call = aggregate.expr()->as<velox::core::CallExpr>();
      VELOX_CHECK_NOT_NULL(call, "Aggregate expression must be a call");
      outputNames.push_back(newName(velox::exec::sanitizeName(call->name())));
      if (alias.has_value()) {
        mappings.addUserName(outputNames.back(), "");
      }
    }

    exprs.emplace_back(std::move(expr));
  }
}

PlanBuilder& PlanBuilder::rollup(
    const std::vector<ExprApi>& groupingKeys,
    const std::vector<ExprApi>& aggregates,
    const std::string& groupingSetIndexName) {
  // ROLLUP(a, b, c) -> [[0,1,2], [0,1], [0], []]
  std::vector<std::vector<int32_t>> groupingSets;
  groupingSets.reserve(groupingKeys.size() + 1);

  for (size_t i = groupingKeys.size(); i > 0; --i) {
    std::vector<int32_t> indices(i);
    std::iota(indices.begin(), indices.end(), 0);
    groupingSets.push_back(std::move(indices));
  }
  groupingSets.emplace_back();

  return aggregate(
      groupingKeys, groupingSets, aggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::rollup(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates,
    const std::string& groupingSetIndexName) {
  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);

  return rollup(parse(groupingKeys), parsedAggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::cube(
    const std::vector<ExprApi>& groupingKeys,
    const std::vector<ExprApi>& aggregates,
    const std::string& groupingSetIndexName) {
  // CUBE(a, b) -> [[0,1], [0], [1], []]
  const size_t n = groupingKeys.size();

  const size_t numSets = 1ULL << n;
  std::vector<std::vector<int32_t>> groupingSets;
  groupingSets.reserve(numSets);

  for (size_t mask = numSets; mask > 0; --mask) {
    size_t bits = mask - 1;
    std::vector<int32_t> indices;
    for (size_t i = 0; i < n; ++i) {
      if (bits & (1ULL << (n - 1 - i))) {
        indices.push_back(static_cast<int32_t>(i));
      }
    }
    groupingSets.push_back(std::move(indices));
  }

  return aggregate(
      groupingKeys, groupingSets, aggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::cube(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates,
    const std::string& groupingSetIndexName) {
  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);

  return cube(parse(groupingKeys), parsedAggregates, groupingSetIndexName);
}

PlanBuilder& PlanBuilder::distinct() {
  VELOX_USER_CHECK_NOT_NULL(
      node_, "Distinct aggregation node cannot be a leaf node");

  const auto& inputType = node_->outputType();

  std::vector<ExprPtr> keyExprs;
  keyExprs.reserve(inputType->size());
  for (auto i = 0; i < inputType->size(); i++) {
    keyExprs.push_back(
        makeInputRef(inputType->childAt(i), inputType->nameOf(i)));
  }

  node_ = std::make_shared<AggregateNode>(
      nextId(),
      std::move(node_),
      std::move(keyExprs),
      std::vector<AggregateNode::GroupingSet>{},
      std::vector<AggregateExprPtr>{},
      inputType->names());

  return *this;
}

PlanBuilder& PlanBuilder::unnest(
    const std::vector<ExprApi>& unnestExprs,
    const std::optional<ExprApi>& ordinality,
    const std::optional<std::string>& alias,
    const std::vector<std::string>& unnestAliases) {
  if (!node_) {
    values(velox::ROW({}), {velox::Variant::row({})});
  }

  // An array unnests into one column, a map into two.
  std::vector<ExprPtr> exprs;
  exprs.reserve(unnestExprs.size());
  size_t numColumns{0};
  for (const auto& unnestExpr : unnestExprs) {
    auto expr = resolveScalarTypes(unnestExpr.expr());
    VELOX_USER_CHECK(
        expr->type()->isArray() || expr->type()->isMap(),
        "Unsupported type to unnest: {}",
        expr->type()->toString());
    numColumns += expr->type()->size();
    exprs.push_back(std::move(expr));
  }

  // User-given names of the unnested columns and of the ordinality column.
  // An unset name means generate one.
  std::vector<std::optional<std::string>> columnAliases;
  columnAliases.reserve(numColumns);
  std::optional<std::string> ordinalityAlias;
  if (!unnestAliases.empty()) {
    VELOX_USER_CHECK(
        alias.has_value(), "A column alias list requires a relation alias");
    for (const auto& unnestExpr : unnestExprs) {
      VELOX_USER_CHECK(
          unnestExpr.unnestedAliases().empty(),
          "Unnested columns must be named either per expression or as one "
          "list, not both");
    }
    VELOX_USER_CHECK(
        !ordinality.has_value() || !ordinality->alias().has_value(),
        "The ordinality column must be named either by Ordinality().as() or "
        "by the column list, not both");
    VELOX_USER_CHECK_EQ(
        unnestAliases.size(),
        numColumns + (ordinality.has_value() ? 1 : 0),
        "Column alias list size does not match the number of unnest output "
        "columns: {}",
        *alias);
    columnAliases.assign(
        unnestAliases.begin(), unnestAliases.begin() + numColumns);
    if (ordinality.has_value()) {
      ordinalityAlias = unnestAliases.back();
    }
  } else {
    for (size_t i = 0; i < unnestExprs.size(); ++i) {
      const auto& aliases = unnestExprs[i].unnestedAliases();
      const auto numExprColumns = exprs[i]->type()->size();
      if (aliases.empty()) {
        columnAliases.resize(columnAliases.size() + numExprColumns);
      } else {
        VELOX_USER_CHECK_EQ(
            aliases.size(),
            numExprColumns,
            "Number of unnestAs names must match the number of columns the "
            "expression unnests into");
        columnAliases.insert(
            columnAliases.end(), aliases.begin(), aliases.end());
      }
    }
    if (ordinality.has_value()) {
      ordinalityAlias = ordinality->alias();
    }
  }

  // Create new mappings for unnested columns, then merge with existing.
  NameMappings unnestMapping;
  NameTracker tracker(allowAmbiguousOutputNames_, unnestMapping);
  for (const auto& name : columnAliases) {
    if (name.has_value()) {
      tracker.track(*name);
    }
  }
  if (ordinalityAlias.has_value()) {
    tracker.track(*ordinalityAlias);
  }

  // Returns the output column for 'name'. An unset name gets a generated one,
  // which the relation alias still reaches, so `alias.*` finds the column.
  const auto addOutput = [&](const std::optional<std::string>& name,
                             const std::string& hint) {
    if (!name.has_value()) {
      auto output = newName(hint);
      if (alias.has_value()) {
        unnestMapping.add(NameMappings::QualifiedName{alias, output}, output);
      }
      return output;
    }
    if (name->empty()) {
      VELOX_USER_CHECK(
          allowAmbiguousOutputNames_, "Empty column alias is not allowed");
      auto output = newName(hint);
      unnestMapping.addUserName(output, "");
      return output;
    }
    auto output = newName(*name);
    tracker.addNamed(*name, output, alias);
    return output;
  };

  std::vector<std::vector<std::string>> outputNames;
  outputNames.reserve(exprs.size());
  size_t column{0};
  for (const auto& expr : exprs) {
    auto& exprNames = outputNames.emplace_back();
    if (expr->type()->isArray()) {
      exprNames.push_back(addOutput(columnAliases[column++], "e"));
    } else {
      exprNames.push_back(addOutput(columnAliases[column++], "k"));
      exprNames.push_back(addOutput(columnAliases[column++], "v"));
    }
  }

  std::optional<std::string> ordinalityName;
  if (ordinality.has_value()) {
    ordinalityName = addOutput(ordinalityAlias, "ordinality");
  }

  node_ = std::make_shared<UnnestNode>(
      nextId(),
      std::move(node_),
      std::move(exprs),
      std::move(outputNames),
      std::move(ordinalityName),
      /*flattenArrayOfRows=*/false);

  outputMapping_->merge(unnestMapping);

  return *this;
}

PlanBuilder& PlanBuilder::join(
    const PlanBuilder& right,
    const std::string& condition,
    JoinType joinType,
    std::vector<std::pair<std::string, std::string>> hints) {
  std::optional<ExprApi> conditionExpr;
  if (!condition.empty()) {
    conditionExpr = context_.sqlParser->parseExpr(condition);
  }

  return join(right, conditionExpr, joinType, std::move(hints));
}

namespace {

// Resolves 'id' against 'rowType', then 'outerScope'. A qualified reference is
// a struct field access, so it resolves to nothing here.
ExprPtr resolveColumnId(
    const std::optional<std::string>& alias,
    const std::string& id,
    const velox::RowType& rowType,
    const PlanBuilder::Scope& outerScope) {
  if (alias.has_value()) {
    return nullptr;
  }
  if (auto index = rowType.getChildIdxIfExists(id)) {
    return makeInputRef(rowType.childAt(*index), id);
  }
  if (outerScope != nullptr) {
    if (auto expr = outerScope(alias, id)) {
      return expr;
    }
  }
  VELOX_USER_FAIL(
      "Cannot resolve column: {}. Input columns: {}",
      id,
      fmt::join(rowType.names(), ", "));
}

ExprPtr resolveJoinInputName(
    const std::optional<std::string>& alias,
    const std::string& name,
    const NameMappings& mapping,
    const velox::RowTypePtr& inputRowType,
    const PlanBuilder::Scope& outerScope,
    bool columnsById) {
  if (columnsById) {
    return resolveColumnId(alias, name, *inputRowType, outerScope);
  }
  if (alias.has_value()) {
    if (auto id = mapping.lookup(alias.value(), name)) {
      return makeInputRef(inputRowType->findChild(id.value()), id.value());
    }

    // The ON condition may reference outer-scope columns when the JOIN
    // sits inside a correlated subquery.
    if (outerScope) {
      return outerScope(alias, name);
    }
    return nullptr;
  }

  if (auto id = mapping.lookup(name)) {
    return makeInputRef(inputRowType->findChild(id.value()), id.value());
  }

  if (outerScope) {
    if (auto expr = outerScope(alias, name)) {
      return expr;
    }
  }

  VELOX_USER_FAIL(
      "Cannot resolve column in join input: {}. Input columns: {}",
      NameMappings::QualifiedName{alias, name}.toString(),
      NameMappings::join(mapping.names(inputRowType->names())));
}
} // namespace

PlanBuilder& PlanBuilder::join(
    const PlanBuilder& right,
    const std::optional<ExprApi>& condition,
    JoinType joinType,
    std::vector<std::pair<std::string, std::string>> hints) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Join node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(right.node_);

  // User-facing column names may have duplicates between left and right side.
  // Columns that are unique can be referenced as is. Columns that are not
  // unique must be referenced using an alias.
  outputMapping_->merge(*right.outputMapping_);

  auto inputRowType = node_->outputType()->unionWith(right.node_->outputType());

  ExprPtr expr;
  if (condition.has_value()) {
    expr = resolver_.coerceToBoolean(
        resolver_.resolveScalarTypes(
            condition->expr(),
            [&](const auto& alias, const auto& name) {
              return resolveJoinInputName(
                  alias,
                  name,
                  *outputMapping_,
                  inputRowType,
                  outerScope_,
                  context_.columnsById);
            }),
        "Join condition");
  }

  node_ = std::make_shared<JoinNode>(
      nextId(),
      std::move(node_),
      right.node_,
      joinType,
      std::move(expr),
      std::move(hints));

  return *this;
}

PlanBuilder& PlanBuilder::lateralJoin(
    const PlanBuilder& right,
    const std::string& condition,
    JoinType joinType) {
  std::optional<ExprApi> conditionExpr;
  if (!condition.empty()) {
    conditionExpr = context_.sqlParser->parseExpr(condition);
  }

  return lateralJoin(right, conditionExpr, joinType);
}

PlanBuilder& PlanBuilder::lateralJoin(
    const PlanBuilder& right,
    const std::optional<ExprApi>& condition,
    JoinType joinType) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Lateral join node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(right.node_);

  outputMapping_->merge(*right.outputMapping_);

  auto inputRowType = node_->outputType()->unionWith(right.node_->outputType());

  ExprPtr expr;
  if (condition.has_value()) {
    expr = resolver_.coerceToBoolean(
        resolver_.resolveScalarTypes(
            condition->expr(),
            [&](const auto& alias, const auto& name) {
              return resolveJoinInputName(
                  alias,
                  name,
                  *outputMapping_,
                  inputRowType,
                  outerScope_,
                  context_.columnsById);
            }),
        "Join condition");
  }

  node_ = std::make_shared<LateralJoinNode>(
      nextId(), std::move(node_), right.node_, joinType, std::move(expr));

  return *this;
}

PlanBuilder& PlanBuilder::vectorSearch(
    const PlanBuilder& build,
    const std::string& condition,
    JoinType joinType,
    const VectorSearch& search) {
  std::optional<ExprApi> conditionExpr;
  if (!condition.empty()) {
    conditionExpr = context_.sqlParser->parseExpr(condition);
  }
  return vectorSearch(build, conditionExpr, joinType, search);
}

PlanBuilder& PlanBuilder::vectorSearch(
    const PlanBuilder& build,
    const std::optional<ExprApi>& condition,
    JoinType joinType,
    const VectorSearch& search) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Vector search node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(build.node_);

  auto resolve = [&](const NameMappings& mapping,
                     const velox::RowType& inputType,
                     const std::string& name,
                     std::string_view side) {
    if (context_.columnsById) {
      VELOX_USER_CHECK(
          inputType.containsChild(name),
          "Cannot resolve column in vector search {} input: {}. Input columns: {}",
          side,
          name,
          fmt::join(inputType.names(), ", "));
      return name;
    }
    auto resolved = mapping.lookup(name);
    VELOX_USER_CHECK(
        resolved.has_value(),
        "Cannot resolve column in vector search {} input: {}. Input columns: {}",
        side,
        name,
        NameMappings::join(mapping.names(inputType.names())));
    return std::move(resolved.value());
  };

  auto mapping = std::make_shared<NameMappings>(*outputMapping_);
  mapping->merge(*build.outputMapping_);
  ExprPtr conditionExpr;
  if (condition.has_value()) {
    const auto inputRowType =
        node_->outputType()->unionWith(build.node_->outputType());
    conditionExpr = resolver_.coerceToBoolean(
        resolver_.resolveScalarTypes(
            condition->expr(),
            [&](const auto& alias, const auto& name) {
              return resolveJoinInputName(
                  alias,
                  name,
                  *mapping,
                  inputRowType,
                  outerScope_,
                  context_.columnsById);
            }),
        "Vector search condition");
  }
  auto probeEmbedding = resolve(
      *outputMapping_, *node_->outputType(), search.probeEmbedding, "probe");
  auto buildEmbedding = resolve(
      *build.outputMapping_,
      *build.node_->outputType(),
      search.buildEmbedding,
      "build");
  std::optional<std::string> scoreName;
  if (search.scoreName.has_value()) {
    scoreName = newName(search.scoreName.value());
    NameMappings scoreMapping;
    scoreMapping.add(search.scoreName.value(), scoreName.value());
    mapping->merge(scoreMapping);
  }

  node_ = std::make_shared<VectorSearchNode>(
      nextId(),
      std::move(node_),
      build.node_,
      joinType,
      std::move(conditionExpr),
      std::move(probeEmbedding),
      std::move(buildEmbedding),
      search.metric,
      search.k,
      scoreName,
      search.hints);

  outputMapping_ = std::move(mapping);

  return *this;
}

PlanBuilder& PlanBuilder::joinUsing(
    const PlanBuilder& right,
    const std::vector<std::string>& columns,
    JoinType joinType) {
  VELOX_USER_CHECK(!columns.empty(), "USING columns cannot be empty");
  VELOX_USER_CHECK_NOT_NULL(node_, "Join node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(right.node_);

  // Find internal IDs for each USING column from both sides before merge.
  std::vector<UsingColumn> usingColumns;
  usingColumns.reserve(columns.size());
  folly::F14FastSet<std::string_view> uniqueColumns;
  for (const auto& column : columns) {
    VELOX_USER_CHECK(
        uniqueColumns.emplace(column).second,
        "Column appears multiple times in USING clause: {}",
        column);
    auto leftId = outputMapping_->lookup(column);
    VELOX_USER_CHECK(
        leftId.has_value(),
        "USING column not found on the left side of the join: {}",
        column);
    auto rightId = right.outputMapping_->lookup(column);
    VELOX_USER_CHECK(
        rightId.has_value(),
        "USING column not found on the right side of the join: {}",
        column);
    usingColumns.push_back({column, leftId.value(), rightId.value()});
  }

  const std::string& equalityFunction =
      resolver_.standardFunctionName(StandardFunction::kEqual);

  // Build equi-join condition.
  auto leftType = node_->outputType();
  auto rightType = right.node_->outputType();

  auto commonTypes = computeCommonTypes(usingColumns, leftType, rightType);

  std::vector<ExprPtr> eqExprs;
  eqExprs.reserve(usingColumns.size());
  for (size_t i = 0; i < usingColumns.size(); ++i) {
    const auto& column = usingColumns[i];
    auto leftRef = makeCoercedRef(
        leftType->findChild(column.leftId), column.leftId, commonTypes[i]);
    auto rightRef = makeCoercedRef(
        rightType->findChild(column.rightId), column.rightId, commonTypes[i]);

    eqExprs.push_back(
        std::make_shared<CallExpr>(
            velox::BOOLEAN(), equalityFunction, leftRef, rightRef));
  }

  ExprPtr condition;
  if (eqExprs.size() == 1) {
    condition = std::move(eqExprs[0]);
  } else {
    condition = std::make_shared<SpecialFormExpr>(
        velox::BOOLEAN(), SpecialForm::kAnd, std::move(eqExprs));
  }

  // Merge mappings and create JoinNode.
  outputMapping_->merge(*right.outputMapping_);

  node_ = std::make_shared<JoinNode>(
      nextId(), std::move(node_), right.node_, joinType, std::move(condition));

  // Add projection to deduplicate USING columns.
  addJoinUsingProjection(usingColumns, joinType, commonTypes);

  return *this;
}

std::vector<velox::TypePtr> PlanBuilder::computeCommonTypes(
    const std::vector<UsingColumn>& usingColumns,
    const velox::RowTypePtr& leftType,
    const velox::RowTypePtr& rightType) {
  std::vector<velox::TypePtr> commonTypes;
  commonTypes.reserve(usingColumns.size());

  for (const auto& column : usingColumns) {
    auto leftColumnType = leftType->findChild(column.leftId);
    auto rightColumnType = rightType->findChild(column.rightId);

    if (*leftColumnType == *rightColumnType) {
      commonTypes.push_back(nullptr);
      continue;
    }

    if (context_.coercer == nullptr) {
      VELOX_USER_FAIL(
          "USING column has different types on left and right sides of the join: ({} vs {}) for {}",
          leftColumnType->toString(),
          rightColumnType->toString(),
          column.name);
    }

    auto commonType =
        context_.coercer->leastCommonSuperType(leftColumnType, rightColumnType);
    VELOX_USER_CHECK_NOT_NULL(
        commonType,
        "USING column has incompatible types on left and right sides of the join: ({} vs {}) for {}",
        leftColumnType->toString(),
        rightColumnType->toString(),
        column.name);
    commonTypes.push_back(commonType);
  }
  return commonTypes;
}

void PlanBuilder::addJoinUsingProjection(
    const std::vector<UsingColumn>& usingColumns,
    JoinType joinType,
    const std::vector<velox::TypePtr>& commonTypes) {
  auto joinOutputType = node_->outputType();

  std::vector<std::string> outputNames;
  std::vector<ExprPtr> exprs;
  outputNames.reserve(joinOutputType->size());
  exprs.reserve(joinOutputType->size());
  auto newOutputMapping = std::make_shared<NameMappings>();

  // Emit USING columns first (one copy each). A column cast to the common type
  // produces a new value and gets a fresh id; a passthrough keeps its source
  // id.
  for (size_t i = 0; i < usingColumns.size(); ++i) {
    const auto& column = usingColumns[i];
    auto leftColumnType = joinOutputType->findChild(column.leftId);
    auto rightColumnType = joinOutputType->findChild(column.rightId);

    if (joinType == JoinType::kFull) {
      // Coalesce left and right for FULL OUTER joins.
      auto leftRef =
          makeCoercedRef(leftColumnType, column.leftId, commonTypes[i]);
      auto rightRef =
          makeCoercedRef(rightColumnType, column.rightId, commonTypes[i]);
      exprs.push_back(
          std::make_shared<SpecialFormExpr>(
              leftRef->type(), SpecialForm::kCoalesce, leftRef, rightRef));
      outputNames.push_back(newName(column.name));
    } else {
      // INNER/LEFT use the left column; RIGHT uses the right column.
      const auto& sourceId =
          joinType == JoinType::kRight ? column.rightId : column.leftId;
      const auto& sourceType =
          joinType == JoinType::kRight ? rightColumnType : leftColumnType;
      exprs.push_back(makeCoercedRef(sourceType, sourceId, commonTypes[i]));
      const bool coerced =
          commonTypes[i] != nullptr && *sourceType != *commonTypes[i];
      outputNames.push_back(coerced ? newName(column.name) : sourceId);
    }

    newOutputMapping->add(column.name, outputNames.back());
  }

  // Emit all non-USING columns from both sides in order.
  for (size_t i = 0; i < joinOutputType->size(); i++) {
    const auto& id = joinOutputType->nameOf(i);

    if (UsingColumn::containsId(usingColumns, id)) {
      continue;
    }

    if (outputMapping_->isHidden(id)) {
      continue;
    }

    outputNames.push_back(id);
    exprs.push_back(makeInputRef(joinOutputType->childAt(i), id));

    for (const auto& qualifiedName : outputMapping_->reverseLookup(id)) {
      newOutputMapping->add(qualifiedName, id);
    }

    newOutputMapping->copyUserName(id, *outputMapping_);
  }

  node_ = std::make_shared<ProjectNode>(
      nextId(), std::move(node_), std::move(outputNames), std::move(exprs));

  newOutputMapping->copyAmbiguousNames(*outputMapping_);
  newOutputMapping->enableUnqualifiedAccess();
  outputMapping_ = std::move(newOutputMapping);
}

PlanBuilder& PlanBuilder::unionAll(const PlanBuilder& other) {
  VELOX_USER_CHECK_NOT_NULL(node_, "UnionAll node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(other.node_);

  node_ = std::make_shared<SetNode>(
      nextId(),
      std::vector<LogicalPlanNodePtr>{node_, other.node_},
      SetOperation::kUnionAll);

  return *this;
}

PlanBuilder& PlanBuilder::intersect(const PlanBuilder& other) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Intersect node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(other.node_);

  node_ = std::make_shared<SetNode>(
      nextId(),
      std::vector<LogicalPlanNodePtr>{std::move(node_), other.node_},
      SetOperation::kIntersect);

  return *this;
}

PlanBuilder& PlanBuilder::except(const PlanBuilder& other) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Intersect node cannot be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(other.node_);

  node_ = std::make_shared<SetNode>(
      nextId(),
      std::vector<LogicalPlanNodePtr>{std::move(node_), other.node_},
      SetOperation::kExcept);

  return *this;
}

PlanBuilder& PlanBuilder::setOperation(
    SetOperation op,
    const PlanBuilder& other) {
  // Do not use std::move(*this) — that invalidates resolver_ members
  // (e.g. context_.planNodeIdGenerator becomes null), causing crashes when the
  // builder is used for expression resolution after the set operation.
  VELOX_CHECK_NOT_NULL(node_);
  VELOX_CHECK_NOT_NULL(other.node_);

  std::vector<LogicalPlanNodePtr> nodes;
  nodes.reserve(2);
  nodes.push_back(std::move(node_));
  nodes.push_back(other.node_);

  // *this is the left branch, so its mapping supplies the output names.
  setOperationImpl(op, std::move(nodes), outputMapping_);
  return *this;
}

PlanBuilder& PlanBuilder::setOperation(
    SetOperation op,
    const std::vector<PlanBuilder>& inputs) {
  VELOX_USER_CHECK_NULL(node_, "setOperation must be a leaf");
  VELOX_USER_CHECK_GE(
      inputs.size(), 2, "Set operation requires at least 2 inputs");

  std::vector<LogicalPlanNodePtr> nodes;
  nodes.reserve(inputs.size());
  for (const auto& builder : inputs) {
    VELOX_CHECK_NOT_NULL(builder.node_);
    nodes.push_back(builder.node_);
  }

  setOperationImpl(op, std::move(nodes), inputs.front().outputMapping_);
  return *this;
}

namespace {

// Maps the first branch's names to the set operation's actual output ids, which
// may differ from 'firstBranchIds' where a column was coerced. The output
// belongs to no relation, so it keeps the column names and drops the relation
// aliases.
std::shared_ptr<NameMappings> remapSetOutputMapping(
    const std::vector<std::string>& firstBranchIds,
    const std::vector<std::string>& outputIds,
    const NameMappings& firstBranchMapping) {
  auto mapping = std::make_shared<NameMappings>();
  for (size_t i = 0; i < outputIds.size(); ++i) {
    const auto& oldId = firstBranchIds[i];
    const auto& newId = outputIds[i];
    const std::vector<NameMappings::QualifiedName> names =
        firstBranchMapping.reverseLookup(oldId);
    for (const auto& name : names) {
      mapping->add(name, newId);
    }
    if (const auto* userName = firstBranchMapping.userName(oldId)) {
      mapping->addUserName(newId, *userName);
    }
    if (!names.empty() && firstBranchMapping.isHidden(oldId)) {
      mapping->markHidden(newId);
    }
  }
  mapping->copyAmbiguousNames(firstBranchMapping);
  mapping->clearAliases();
  return mapping;
}

} // namespace

void PlanBuilder::coerceSetInputs(std::vector<LogicalPlanNodePtr>& nodes) {
  // Find the common supertype for each column across all branches.
  const auto& firstRowType = nodes[0]->outputType();
  auto targetTypes = firstRowType->children();

  for (size_t i = 1; i < nodes.size(); ++i) {
    const auto& rowType = nodes[i]->outputType();

    SetNode::checkNumColumns(*firstRowType, *rowType);

    for (uint32_t j = 0; j < firstRowType->size(); ++j) {
      const auto& currentType = targetTypes[j];
      const auto& nextType = rowType->childAt(j);

      if (*currentType == *nextType) {
        continue;
      }

      auto commonType =
          context_.coercer->leastCommonSuperType(currentType, nextType);
      if (commonType == nullptr) {
        SetNode::failIncompatibleTypes(
            firstRowType->nameOf(j), j, *currentType, *nextType);
      }

      targetTypes[j] = commonType;
    }
  }

  for (auto& node : nodes) {
    const auto& inputRowType = node->outputType();
    auto outputNames = inputRowType->names();
    std::vector<ExprPtr> exprs;
    exprs.reserve(inputRowType->size());

    bool needsCast = false;
    for (uint32_t i = 0; i < inputRowType->size(); ++i) {
      const auto& inputType = inputRowType->childAt(i);
      const auto& targetType = targetTypes[i];
      if (*inputType == *targetType) {
        exprs.push_back(makeInputRef(inputType, inputRowType->nameOf(i)));
      } else {
        needsCast = true;
        exprs.push_back(resolver_.coerce(
            makeInputRef(inputType, inputRowType->nameOf(i)), targetType));
        outputNames[i] = newName(inputRowType->nameOf(i));
      }
    }

    if (needsCast) {
      node = std::make_shared<ProjectNode>(
          nextId(), std::move(node), std::move(outputNames), std::move(exprs));
    }
  }
}

void PlanBuilder::setOperationImpl(
    SetOperation op,
    std::vector<LogicalPlanNodePtr> nodes,
    const std::shared_ptr<NameMappings>& firstBranchMapping) {
  // The set operation's output ids are the first branch's; capture them before
  // coercion may replace some.
  const auto firstBranchIds = nodes[0]->outputType()->names();

  if (context_.coercer != nullptr) {
    coerceSetInputs(nodes);
  }

  node_ = std::make_shared<SetNode>(nextId(), std::move(nodes), op);

  outputMapping_ = remapSetOutputMapping(
      firstBranchIds, node_->outputType()->names(), *firstBranchMapping);
}

PlanBuilder& PlanBuilder::sort(const std::vector<std::string>& sortingKeys) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Sort node cannot be a leaf node");

  std::vector<SortingField> sortingFields;
  sortingFields.reserve(sortingKeys.size());

  for (const auto& key : sortingKeys) {
    auto orderBy = context_.sqlParser->parseOrderByExpr(key);
    auto expr = resolveScalarTypes(orderBy.expr);

    sortingFields.push_back(
        SortingField{expr, SortOrder(orderBy.ascending, orderBy.nullsFirst)});
  }

  node_ = std::make_shared<SortNode>(
      nextId(), std::move(node_), std::move(sortingFields));

  return *this;
}

PlanBuilder& PlanBuilder::sort(const std::vector<SortKey>& sortingKeys) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Sort node cannot be a leaf node");

  std::vector<SortingField> sortingFields;
  sortingFields.reserve(sortingKeys.size());

  for (const auto& key : sortingKeys) {
    auto expr = resolveScalarTypes(key.expr.expr());

    sortingFields.push_back(
        SortingField{expr, SortOrder(key.ascending, key.nullsFirst)});
  }

  node_ = std::make_shared<SortNode>(
      nextId(), std::move(node_), std::move(sortingFields));

  return *this;
}

PlanBuilder& PlanBuilder::limit(int64_t offset, int64_t count) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Limit node cannot be a leaf node");

  node_ =
      std::make_shared<LimitNode>(nextId(), std::move(node_), offset, count);

  return *this;
}

PlanBuilder& PlanBuilder::offset(int64_t offset) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Offset node cannot be a leaf node");

  node_ = std::make_shared<LimitNode>(
      nextId(), std::move(node_), offset, std::numeric_limits<int64_t>::max());

  return *this;
}

PlanBuilder& PlanBuilder::tableWrite(
    std::string connectorId,
    std::string schemaName,
    std::string tableName,
    WriteKind kind,
    std::vector<std::string> columnNames,
    const std::vector<ExprApi>& columnExprs,
    folly::F14FastMap<std::string, std::string> options) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Table write node cannot be a leaf node");
  VELOX_USER_CHECK_EQ(columnNames.size(), columnExprs.size());
  if (kind == WriteKind::kDelete) {
    VELOX_USER_CHECK_EQ(columnNames.size(), 0, "Delete writes no columns");
  } else {
    VELOX_USER_CHECK_GT(columnNames.size(), 0);
  }

  SchemaTableName schemaTableName{std::move(schemaName), std::move(tableName)};

  std::vector<ExprPtr> columnExpressions;
  columnExpressions.reserve(columnExprs.size());
  for (const auto& expr : columnExprs) {
    columnExpressions.push_back(resolveScalarTypes(expr.expr()));
  }

  if (kind == WriteKind::kInsert || kind == WriteKind::kVectorIndexRefresh ||
      kind == WriteKind::kDelete) {
    auto metadata = findMetadata(connectorId);
    auto table = metadata->findTable(schemaTableName);
    VELOX_USER_CHECK_NOT_NULL(
        table, "Table not found: {}", schemaTableName.toString());

    if (kind != WriteKind::kDelete) {
      // Check input types.
      const auto& schema = table->type();

      // A connector reports canonical column names, so only the user-written
      // name is reduced by the dialect's identifier rule. A matched column is
      // recorded under the name the connector uses for it.
      for (auto i = 0; i < columnNames.size(); i++) {
        auto& name = columnNames[i];
        const auto index = schema->getChildIdxIfExists(
            context_.identifierCanonicalizer
                ? context_.identifierCanonicalizer(name)
                : name);
        VELOX_USER_CHECK(
            index.has_value(),
            "Column not found: '{}' in table {}",
            name,
            schemaTableName.toString());

        name = schema->nameOf(index.value());

        const auto& inputType = columnExpressions[i]->type();
        const auto& schemaType = schema->childAt(index.value());

        if (!schemaType->equivalent(*inputType)) {
          if (context_.coercer != nullptr &&
              context_.coercer->coerce(inputType, schemaType)) {
            columnExpressions[i] =
                resolver_.coerce(columnExpressions[i], schemaType);
          } else {
            VELOX_USER_FAIL(
                "Wrong column type: {} vs. {}, column '{}' in table {}",
                inputType->toString(),
                schemaType->toString(),
                name,
                schemaTableName.toString());
          }
        }
      }
    }
  }

  node_ = std::make_shared<TableWriteNode>(
      nextId(),
      std::move(node_),
      std::move(connectorId),
      std::move(schemaTableName),
      kind,
      std::move(columnNames),
      std::move(columnExpressions),
      std::move(options));

  return *this;
}

PlanBuilder& PlanBuilder::tableWrite(
    std::string tableName,
    WriteKind kind,
    std::vector<std::string> columnNames,
    folly::F14FastMap<std::string, std::string> options) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Table write node cannot be a leaf node");
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  VELOX_USER_CHECK(context_.defaultSchema.has_value());

  auto outputColumns = findOrAssignOutputNames();
  std::vector<ExprApi> columnExprs;
  columnExprs.reserve(outputColumns.size());
  for (const auto& column : outputColumns) {
    columnExprs.emplace_back(column.toCol());
  }

  return tableWrite(
      context_.defaultConnectorId.value(),
      context_.defaultSchema.value(),
      std::move(tableName),
      kind,
      std::move(columnNames),
      columnExprs,
      std::move(options));
}

PlanBuilder& PlanBuilder::tableDelete(
    std::string connectorId,
    std::string schemaName,
    std::string tableName) {
  return tableWrite(
      std::move(connectorId),
      std::move(schemaName),
      std::move(tableName),
      WriteKind::kDelete,
      /*columnNames=*/{},
      /*columnExprs=*/std::vector<ExprApi>{});
}

PlanBuilder& PlanBuilder::tableDelete(std::string tableName) {
  VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
  VELOX_USER_CHECK(context_.defaultSchema.has_value());
  return tableDelete(
      context_.defaultConnectorId.value(),
      context_.defaultSchema.value(),
      std::move(tableName));
}

PlanBuilder& PlanBuilder::observe(
    std::string_view name,
    const std::vector<std::string>& aggregates,
    const std::vector<std::string>& values) {
  std::vector<ExprApi> parsedAggregates;
  parseAggregates(*context_.sqlParser, aggregates, parsedAggregates);
  return observe(name, parsedAggregates, parse(values));
}

PlanBuilder& PlanBuilder::observe(
    std::string_view name,
    const std::vector<ExprApi>& aggregates,
    const std::vector<ExprApi>& values) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Observe node cannot be a leaf node");

  std::vector<std::string> aggregateNames;
  std::vector<AggregateExprPtr> aggregateExprs;
  NameMappings aggregateMapping;
  resolveAggregates(
      aggregates, aggregateNames, aggregateExprs, aggregateMapping);
  aggregateMapping.enableUnqualifiedAccess();

  // The values read the aggregates' results by their aliases.
  const auto resolveAggregate = [&](const std::optional<std::string>& alias,
                                    const std::string& columnName) -> ExprPtr {
    const auto id =
        alias.has_value() ? std::nullopt : aggregateMapping.lookup(columnName);
    VELOX_USER_CHECK(
        id.has_value(),
        "Observed value must read the observation's aggregates: {}",
        columnName);
    const auto index =
        std::find(aggregateNames.begin(), aggregateNames.end(), id.value()) -
        aggregateNames.begin();
    return makeInputRef(aggregateExprs[index]->type(), id.value());
  };

  std::vector<ExprPtr> valueExprs;
  std::vector<std::string> valueNames;
  valueExprs.reserve(values.size());
  valueNames.reserve(values.size());
  for (const auto& value : values) {
    VELOX_USER_CHECK(
        value.name().has_value() && !value.name()->empty(),
        "Observed value must have an alias: {}",
        value.expr()->toString());
    valueExprs.push_back(
        resolver_.resolveScalarTypes(value.expr(), resolveAggregate));
    valueNames.push_back(value.name().value());
  }

  node_ = std::make_shared<ObserveNode>(
      nextId(),
      std::move(node_),
      std::string(name),
      std::move(aggregateExprs),
      std::move(aggregateNames),
      std::move(valueExprs),
      std::move(valueNames));
  return *this;
}

PlanBuilder& PlanBuilder::sample(
    double percentage,
    SampleNode::SampleMethod sampleMethod) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Sample node cannot be a leaf node");
  VELOX_USER_CHECK_GE(percentage, 0.0, "Sample percentage must be >= 0");
  VELOX_USER_CHECK_LE(percentage, 100.0, "Sample percentage must be <= 100");

  node_ = std::make_shared<SampleNode>(
      nextId(),
      std::move(node_),
      std::make_shared<ConstantExpr>(
          velox::DOUBLE(), std::make_shared<velox::Variant>(percentage)),
      sampleMethod);

  return *this;
}

PlanBuilder& PlanBuilder::sample(
    const ExprApi& percentage,
    SampleNode::SampleMethod sampleMethod) {
  VELOX_USER_CHECK_NOT_NULL(node_, "Sample node cannot be a leaf node");

  auto expr = resolveScalarTypes(percentage.expr());

  if (!expr->type()->isDouble()) {
    if (context_.coercer != nullptr) {
      if (context_.coercer->coerce(expr->type(), velox::DOUBLE())) {
        expr = resolver_.coerce(expr, velox::DOUBLE());
      } else {
        VELOX_USER_FAIL(
            "Sample percentage must be coercible to double: {}",
            expr->toString());
      }
    } else {
      VELOX_USER_FAIL(
          "Sample percentage must be a double: {}", expr->toString());
    }
  }

  node_ = std::make_shared<SampleNode>(
      nextId(), std::move(node_), std::move(expr), sampleMethod);

  return *this;
}

PlanBuilder PlanBuilder::byColumnName() const {
  return withColumnsById(false);
}

PlanBuilder PlanBuilder::byColumnId() const {
  return withColumnsById(true);
}

PlanBuilder PlanBuilder::withColumnsById(bool columnsById) const {
  VELOX_CHECK_NE(
      context_.columnsById,
      columnsById,
      "Builder already resolves columns by {}",
      columnsById ? "ID" : "name");
  auto context = context_;
  context.columnsById = columnsById;
  PlanBuilder copy{context, allowAmbiguousOutputNames_, outerScope_};
  copy.node_ = node_;
  copy.outputMapping_ = outputMapping_;
  return copy;
}

ExprPtr PlanBuilder::resolveInputName(
    const std::optional<std::string>& alias,
    const std::string& name) const {
  if (outputMapping_ == nullptr) {
    VELOX_CHECK_NOT_NULL(outerScope_);
    return outerScope_(alias, name);
  }

  if (context_.columnsById) {
    return resolveColumnId(alias, name, *node_->outputType(), outerScope_);
  }

  if (alias.has_value()) {
    if (auto id = outputMapping_->lookup(alias.value(), name)) {
      return makeInputRef(
          node_->outputType()->findChild(id.value()), id.value());
    }

    if (outerScope_ != nullptr) {
      // TODO Figure out how to handle dereference.
      return outerScope_(alias, name);
    }

    return nullptr;
  }

  if (auto id = outputMapping_->lookup(name)) {
    return makeInputRef(node_->outputType()->findChild(id.value()), id.value());
  }

  if (outerScope_ != nullptr) {
    return outerScope_(alias, name);
  }

  VELOX_USER_FAIL(
      "Cannot resolve column: {}. Input columns: {}",
      NameMappings::QualifiedName{alias, name}.toString(),
      NameMappings::join(outputMapping_->names(node_->outputType()->names())));
}

ExprPtr PlanBuilder::resolveScalarTypes(
    const velox::core::ExprPtr& expr) const {
  return resolver_.resolveScalarTypes(
      expr, [&](const auto& alias, const auto& name) {
        return resolveInputName(alias, name);
      });
}

AggregateExprPtr PlanBuilder::resolveAggregateTypes(
    const velox::core::ExprPtr& expr) const {
  return resolver_.resolveAggregateTypes(
      expr, [&](const auto& alias, const auto& name) {
        return resolveInputName(alias, name);
      });
}

WindowExprPtr PlanBuilder::resolveWindowTypes(
    const velox::core::WindowCallExpr& windowCallExpr) const {
  return resolver_.resolveWindowTypes(
      windowCallExpr, [&](const auto& alias, const auto& name) {
        return resolveInputName(alias, name);
      });
}

PlanBuilder& PlanBuilder::as(std::string_view alias) {
  outputMapping_->setAlias(std::string(alias));
  return *this;
}

PlanBuilder& PlanBuilder::clearAliases() {
  outputMapping_->clearAliases();
  return *this;
}

std::string PlanBuilder::newName(const std::string& hint) {
  return context_.nameAllocator->newName(hint);
}

size_t PlanBuilder::numOutput() const {
  VELOX_CHECK_NOT_NULL(node_);
  return node_->outputType()->size();
}

std::vector<std::optional<std::string>> PlanBuilder::outputNames(
    bool includeHiddenColumns) const {
  const auto size = numOutput();
  const auto& inputType = node_->outputType();

  std::vector<std::optional<std::string>> names;
  names.reserve(size);

  for (auto i = 0; i < size; i++) {
    const auto& id = inputType->nameOf(i);

    if (!includeHiddenColumns && outputMapping_->isHidden(id)) {
      continue;
    }

    if (auto userName = outputMapping_->userName(id)) {
      names.push_back(*userName);
    } else {
      names.push_back(pickName(outputMapping_->reverseLookup(id)));
    }
  }

  return names;
}

std::vector<velox::TypePtr> PlanBuilder::outputTypes() const {
  VELOX_CHECK_NOT_NULL(node_);
  return node_->outputType()->children();
}

namespace {

// Iterates visible output columns, applying alias and hidden-column filters.
// Calls 'func(index)' for each visible column index.
template <typename F>
void forEachOutputColumn(
    const PlanBuilder& builder,
    const NameMappings& mappings,
    bool includeHiddenColumns,
    const std::optional<std::string>& alias,
    F&& func) {
  const auto size = builder.numOutput();
  const auto& inputType = builder.planNode()->outputType();

  folly::F14FastSet<std::string> allowedIds;
  if (alias.has_value()) {
    allowedIds = mappings.idsWithAlias(alias.value());
    VELOX_USER_CHECK(!allowedIds.empty(), "Alias not found: {}", alias.value());
  }

  for (size_t i = 0; i < size; i++) {
    const auto& id = inputType->nameOf(i);

    if (!includeHiddenColumns && mappings.isHidden(id)) {
      continue;
    }

    if (alias.has_value() && !allowedIds.contains(id)) {
      continue;
    }

    func(i);
  }
}

} // namespace

ExprApi PlanBuilder::OutputColumnName::toCol() const {
  ExprApi column = alias.has_value() ? Col(name, Col(*alias)) : Col(name);
  if (userName.has_value()) {
    return column.as(*userName);
  }
  return column;
}

std::vector<PlanBuilder::OutputColumnName> PlanBuilder::findOrAssignOutputNames(
    bool includeHiddenColumns,
    const std::optional<std::string>& alias) const {
  std::vector<OutputColumnName> result;
  result.reserve(numOutput());

  forEachOutputColumn(
      *this, *outputMapping_, includeHiddenColumns, alias, [&](size_t index) {
        result.push_back(findOrAssignOutputNameAt(index));
      });

  return result;
}

PlanBuilder::OutputColumnName PlanBuilder::findOrAssignOutputNameAt(
    size_t index) const {
  auto column = findOrAssignResolutionNameAt(index);
  if (!context_.columnsById) {
    return column;
  }
  // By ID, the reference names the column by its ID and carries the
  // user-visible name.
  return OutputColumnName{
      std::nullopt, node_->outputType()->nameOf(index), column.outputName()};
}

PlanBuilder::OutputColumnName PlanBuilder::findOrAssignResolutionNameAt(
    size_t index) const {
  const auto size = numOutput();
  VELOX_CHECK_LT(index, size, "{}", node_->outputType()->toString());

  const auto& id = node_->outputType()->nameOf(index);
  auto names = outputMapping_->reverseLookup(id);

  if (names.empty()) {
    if (const auto* userName = outputMapping_->userName(id)) {
      auto resolutionName = context_.nameAllocator->newName(id);
      outputMapping_->add(resolutionName, id);
      return OutputColumnName{
          std::nullopt, std::move(resolutionName), *userName};
    }

    // Use the internal ID when it is available as a name. If the ID is also
    // an ambiguous user-visible name, allocate a distinct access name.
    outputMapping_->add(id, id);
    std::string resolutionName{id};
    if (outputMapping_->lookup(id) != id) {
      resolutionName = context_.nameAllocator->newName(id);
      outputMapping_->add(resolutionName, id);
    }

    return OutputColumnName{std::nullopt, std::move(resolutionName)};
  }

  // Extract the user-visible column name (same for all entries) and the
  // alias if available. reverseLookup returns at most 2 entries with the
  // same column name: one with alias and one without. There is at most
  // one entry with an alias.
  const auto& columnName = names.front().name;
  std::optional<std::string> columnAlias;
  for (const auto& name : names) {
    if (name.alias.has_value()) {
      columnAlias = name.alias;
    }
  }

  std::optional<std::string> userName;
  if (const auto* mappedUserName = outputMapping_->userName(id);
      mappedUserName != nullptr && *mappedUserName != columnName) {
    userName = *mappedUserName;
  }

  // If the name resolves unambiguously, no alias is needed.
  if (outputMapping_->lookup(columnName) == id) {
    return OutputColumnName{std::nullopt, columnName, std::move(userName)};
  }

  // Name is ambiguous (e.g., same column name from multiple joined tables).
  // Alias is required for disambiguation.
  return OutputColumnName{
      std::move(columnAlias), columnName, std::move(userName)};
}

namespace {

// CHECKs that hidden columns (per 'mappings') appear after all visible
// columns in 'inputType'. Callers that index into the input column vector
// by visible-output position rely on this layout.
void checkHiddenColumnsTrailing(
    const velox::RowType& inputType,
    const NameMappings& mappings) {
  bool sawHidden = false;
  for (uint32_t i = 0; i < inputType.size(); ++i) {
    if (mappings.isHidden(inputType.nameOf(i))) {
      sawHidden = true;
    } else {
      VELOX_CHECK(
          !sawHidden,
          "Hidden columns must follow all visible columns in input type");
    }
  }
}

} // namespace

LogicalPlanNodePtr PlanBuilder::buildOutputNode(
    const std::vector<std::optional<std::string>>& displayNames) {
  const auto& inputType = node_->outputType();
  const auto numColumns = inputType->size();

  VELOX_USER_CHECK_LE(
      displayNames.size(),
      numColumns,
      "displayNames has more entries than output columns");

  // 'displayNames[i]' is indexed by input position; valid because hidden
  // columns are trailing.
  checkHiddenColumnsTrailing(*inputType, *outputMapping_);

  std::vector<OutputNode::Entry> entries;
  entries.reserve(numColumns);

  for (size_t i = 0; i < numColumns; ++i) {
    const auto& id = inputType->nameOf(i);
    if (outputMapping_->isHidden(id)) {
      continue;
    }
    std::string name;
    if (i < displayNames.size() && displayNames[i].has_value()) {
      name = displayNames[i].value();
    } else if (auto userName = outputMapping_->userName(id)) {
      name = *userName;
    } else {
      name = findOrAssignOutputNameAt(i).outputName();
    }
    entries.emplace_back(
        OutputNode::Entry{static_cast<int32_t>(i), std::move(name)});
  }

  return std::make_shared<OutputNode>(nextId(), node_, std::move(entries));
}

LogicalPlanNodePtr PlanBuilder::buildRenameProject() {
  const auto names = outputMapping_->uniqueNames();

  const auto& rowType = node_->outputType();

  std::vector<std::string> outputNames;
  outputNames.reserve(rowType->size());

  std::vector<ExprPtr> exprs;
  exprs.reserve(rowType->size());

  bool needRename = false;
  for (auto i = 0; i < rowType->size(); i++) {
    const auto& id = rowType->nameOf(i);
    const auto& type = rowType->childAt(i);

    auto it = names.find(id);
    if (it != names.end()) {
      outputNames.push_back(it->second);
    } else {
      outputNames.push_back(id);
    }

    if (id != outputNames.back()) {
      needRename = true;
    }

    exprs.push_back(makeInputRef(type, id));
  }

  if (needRename) {
    return std::make_shared<ProjectNode>(
        nextId(), node_, std::move(outputNames), std::move(exprs));
  }

  return node_;
}

LogicalPlanNodePtr PlanBuilder::build(
    const std::vector<std::optional<std::string>>& displayNames) {
  VELOX_USER_CHECK_NOT_NULL(node_);
  VELOX_CHECK_NOT_NULL(outputMapping_);

  if (allowAmbiguousOutputNames_ && !node_->is(NodeKind::kTableWrite)) {
    return buildOutputNode(displayNames);
  }

  VELOX_USER_CHECK(
      displayNames.empty(),
      "displayNames is only supported when the build produces an OutputNode");
  return buildRenameProject();
}

namespace {

// Returns the ids of the anchor's columns named 'keyColumns'.
std::vector<std::string> keyColumnIds(
    const NameMappings& anchorMapping,
    const std::vector<std::string>& keyColumns) {
  std::vector<std::string> ids;
  ids.reserve(keyColumns.size());
  for (const auto& column : keyColumns) {
    auto id = anchorMapping.lookup(column);
    VELOX_USER_CHECK(
        id.has_value(), "Key column not found in the anchor: {}", column);
    ids.push_back(std::move(id.value()));
  }
  return ids;
}

} // namespace

PlanBuilder& PlanBuilder::recursiveCte(
    std::string_view name,
    const PlanBuilder& step) {
  VELOX_USER_CHECK_NOT_NULL(
      node_, "Anchor plan must be set before calling recursiveCte");
  VELOX_USER_CHECK_NOT_NULL(step.node_, "recursiveCte requires a step plan");
  node_ = FixedPointNode::recursiveCte(
      nextId(), std::string(name), node_, step.node_);
  return *this;
}

PlanBuilder& PlanBuilder::iterate(
    std::string_view name,
    const PlanBuilder& step,
    int32_t numIterations,
    const std::vector<std::string>& keyColumns) {
  VELOX_USER_CHECK_NOT_NULL(
      node_, "Anchor plan must be set before calling iterate");
  VELOX_USER_CHECK_NOT_NULL(step.node_, "iterate requires a step plan");
  node_ = FixedPointNode::iterate(
      nextId(),
      std::string(name),
      node_,
      step.node_,
      numIterations,
      keyColumnIds(*outputMapping_, keyColumns));
  return *this;
}

PlanBuilder& PlanBuilder::iterateUntil(
    std::string_view name,
    const PlanBuilder& step,
    const PlanBuilder& convergence,
    int32_t maxIterations,
    bool failAtBound,
    const std::vector<std::string>& keyColumns) {
  VELOX_USER_CHECK_NOT_NULL(
      node_, "Anchor plan must be set before calling iterateUntil");
  VELOX_USER_CHECK_NOT_NULL(step.node_, "iterateUntil requires a step plan");
  VELOX_USER_CHECK_NOT_NULL(
      convergence.node_, "iterateUntil requires a convergence plan");
  node_ = FixedPointNode::iterateUntil(
      nextId(),
      std::string(name),
      node_,
      step.node_,
      convergence.node_,
      maxIterations,
      failAtBound,
      keyColumnIds(*outputMapping_, keyColumns));
  return *this;
}

PlanBuilder& PlanBuilder::fixedPointState(
    const std::string& name,
    const PlanBuilder& anchor) {
  VELOX_USER_CHECK_NULL(node_, "fixedPointState must be a leaf node");
  VELOX_USER_CHECK_NOT_NULL(
      anchor.node_, "Anchor plan must be set before calling fixedPointState");
  const auto& anchorType = anchor.node_->outputType();
  const auto& anchorMapping = *anchor.outputMapping_;
  // Rebuilds the anchor's mappings under fresh ids so each recursive reference
  // site has distinct column ids. Two references joined side by side must not
  // collide on shared anchor ids.
  outputMapping_ = std::make_shared<NameMappings>();
  const auto numColumns = anchorType->size();
  std::vector<std::string> outputNames;
  outputNames.reserve(numColumns);
  for (size_t i = 0; i < numColumns; ++i) {
    const auto& oldId = anchorType->nameOf(i);
    auto newId = newName(oldId);
    for (const auto& qualified : anchorMapping.reverseLookup(oldId)) {
      outputMapping_->add(qualified, newId);
    }
    if (anchorMapping.isHidden(oldId)) {
      outputMapping_->markHidden(newId);
    }
    outputMapping_->copyUserName(newId, anchorMapping);
    outputNames.push_back(std::move(newId));
  }
  node_ = std::make_shared<RecursiveReferenceNode>(
      nextId(), name, ROW(std::move(outputNames), anchorType->children()));
  return *this;
}

} // namespace facebook::axiom::logical_plan

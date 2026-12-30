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

#include "axiom/spark_connect/SparkToAxiom.h"

#include <boost/algorithm/string/predicate.hpp>
#include <folly/String.h>
#include <folly/container/F14Set.h>
#include <limits>

#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/hive/HiveConnectorMetadata.h"
#include "axiom/logical_plan/AggregateCalls.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/IExprRewriter.h"
#include "axiom/logical_plan/NameMappings.h"
#include "axiom/spark_connect/ArrowIpc.h"
#include "axiom/spark_connect/SparkTypes.h"
#include "axiom/spark_connect/table_function.pb.h" // @manual=fbcode//axiom/spark_connect:table_function_proto-cpp
#include "axiom/sql/spark/SparkFunctions.h"
#include "axiom/sql/spark/SparkSqlParser.h"
#include "velox/common/base/Exceptions.h"
#include "velox/connectors/hive/HiveConfig.h"
#include "velox/expression/ExprConstants.h"
#include "velox/functions/sparksql/coercion/SparkCoercions.h"
#include "velox/type/tz/TimeZoneMap.h"
#include "velox/vector/FlatVector.h"

using namespace facebook;

namespace axiom::spark_connect {

namespace lp = facebook::axiom::logical_plan;

namespace {

// Returns the column of 'columns' named 'name', or nullptr if there is none.
// Fails if several have that name.
template <typename Columns>
const typename Columns::value_type* findByName(
    const Columns& columns,
    std::string_view name) {
  const typename Columns::value_type* match = nullptr;
  for (const auto& column : columns) {
    if (column.name == name) {
      VELOX_USER_CHECK_NULL(match, "Reference is ambiguous: {}", name);
      match = &column;
    }
  }
  return match;
}

// Splits a column reference, such as 'a', 't.a' or 'a.f', into its parts.
std::vector<std::string> splitNameParts(const std::string& text) {
  std::vector<std::string> parts;
  folly::split('.', text, parts, /*ignoreEmpty=*/true);
  VELOX_USER_CHECK(!parts.empty(), "Unable to parse identifier: '{}'", text);
  return parts;
}

// Returns the position of the field of 'rowType' named 'name', matched
// case-insensitively, as Spark matches field names.
uint32_t fieldIndex(const velox::RowType& rowType, std::string_view name) {
  for (uint32_t i = 0; i < rowType.size(); ++i) {
    if (boost::iequals(rowType.nameOf(i), name)) {
      return i;
    }
  }
  VELOX_USER_FAIL("Struct field not found: {}", name);
}

// Resolves Spark's 'x[key]', which reaches the resolver as a subscript call
// once the type of 'x' is known:
//  - an array subscript reads a 0-based index, Spark's get();
//  - a map subscript reads a key, Spark's element_at();
//  - a struct subscript with a field name accesses the field.
// Returns nullptr for any other call.
lp::ExprPtr resolveSubscript(
    const std::string& name,
    const std::vector<lp::ExprPtr>& args) {
  if (name != "subscript" || args.size() != 2) {
    return nullptr;
  }

  const auto& type = args[0]->type();
  if (type->isArray()) {
    return std::make_shared<lp::CallExpr>(type->childAt(0), "get", args);
  }
  if (type->isMap()) {
    return std::make_shared<lp::CallExpr>(type->childAt(1), "element_at", args);
  }
  if (!type->isRow() || !args[1]->isConstant() ||
      args[1]->type() != velox::VARCHAR()) {
    return nullptr;
  }

  const auto& rowType = type->asRow();
  const auto index = fieldIndex(
      rowType,
      args[1]
          ->as<lp::ConstantExpr>()
          ->value()
          ->value<velox::TypeKind::VARCHAR>());
  return std::make_shared<lp::SpecialFormExpr>(
      rowType.childAt(index),
      lp::SpecialForm::kDereference,
      args[0],
      std::make_shared<lp::ConstantExpr>(
          velox::VARCHAR(),
          std::make_shared<velox::Variant>(rowType.nameOf(index))));
}

bool isGeneratorFunction(const std::string& functionName) {
  return functionName == "explode" || functionName == "posexplode" ||
      functionName == "explode_outer" || functionName == "posexplode_outer";
}

bool isOuterGenerator(const std::string& functionName) {
  return functionName == "explode_outer" || functionName == "posexplode_outer";
}

// Returns the name of the generator function 'expression' calls, directly or
// under an alias, or an empty string.
std::string findGeneratorFunction(
    const spark::connect::Expression& expression) {
  if (expression.has_unresolved_function() &&
      isGeneratorFunction(expression.unresolved_function().function_name())) {
    return expression.unresolved_function().function_name();
  }
  if (expression.has_alias() &&
      expression.alias().expr().has_unresolved_function() &&
      isGeneratorFunction(
          expression.alias().expr().unresolved_function().function_name())) {
    return expression.alias().expr().unresolved_function().function_name();
  }
  return "";
}

// Returns the Axiom write kind for a Spark save mode.
lp::WriteKind toWriteKind(spark::connect::WriteOperation::SaveMode mode) {
  switch (mode) {
    case spark::connect::WriteOperation::SAVE_MODE_APPEND:
      return lp::WriteKind::kInsert;
    case spark::connect::WriteOperation::SAVE_MODE_UNSPECIFIED:
    case spark::connect::WriteOperation::SAVE_MODE_ERROR_IF_EXISTS:
      return lp::WriteKind::kCreate;
    case spark::connect::WriteOperation::SAVE_MODE_OVERWRITE:
      VELOX_NYI(
          "df.write with mode overwrite is not supported; use df.writeTo");
    case spark::connect::WriteOperation::SAVE_MODE_IGNORE:
      VELOX_NYI("df.write with mode ignore is not supported");
    default:
      VELOX_NYI(
          "Unknown save mode: {}",
          spark::connect::WriteOperation::SaveMode_Name(mode));
  }
}

// Returns the Axiom join type for a Spark join type.
lp::JoinType toJoinType(spark::connect::Join::JoinType joinType) {
  switch (joinType) {
    case spark::connect::Join::JOIN_TYPE_INNER:
      return lp::JoinType::kInner;

    case spark::connect::Join::JOIN_TYPE_LEFT_OUTER:
      return lp::JoinType::kLeft;

    case spark::connect::Join::JOIN_TYPE_RIGHT_OUTER:
      return lp::JoinType::kRight;

    case spark::connect::Join::JOIN_TYPE_FULL_OUTER:
      return lp::JoinType::kFull;

    default:
      VELOX_NYI(
          "Unable to convert join type: {}",
          spark::connect::Join::JoinType_Name(joinType));
  }
}

// Returns the Axiom set operation for a Spark one. 'isAll' keeps duplicates.
lp::SetOperation toSetOperation(
    spark::connect::SetOperation::SetOpType setOpType,
    bool isAll) {
  switch (setOpType) {
    case spark::connect::SetOperation::SET_OP_TYPE_UNION:
      return isAll ? lp::SetOperation::kUnionAll : lp::SetOperation::kUnion;

    case spark::connect::SetOperation::SET_OP_TYPE_INTERSECT:
      return isAll ? lp::SetOperation::kIntersectAll
                   : lp::SetOperation::kIntersect;

    case spark::connect::SetOperation::SET_OP_TYPE_EXCEPT:
      return isAll ? lp::SetOperation::kExceptAll : lp::SetOperation::kExcept;

    default:
      VELOX_NYI(
          "Unable to convert set operation type: {}",
          spark::connect::SetOperation::SetOpType_Name(setOpType));
  }
}

} // namespace

SparkToAxiom::SparkToAxiom(
    std::string catalog,
    std::string schema,
    MemoryPool* pool,
    std::string pythonEnvironmentUri,
    bool ansiEnabled,
    std::shared_ptr<const lp::TableFunctionRegistry> tableFunctions,
    lp::ExprResolver::ConstantEvaluator constantEvaluator)
    : catalog_(std::move(catalog)),
      schema_(std::move(schema)),
      pool_(pool),
      pythonEnvironmentUri_(std::move(pythonEnvironmentUri)),
      builderContext_{
          catalog_,
          schema_,
          std::move(constantEvaluator),
          [pythonUdfs = pythonUdfs_](
              const std::string& name,
              const std::vector<lp::ExprPtr>& args) -> lp::ExprPtr {
            if (const auto it = pythonUdfs->find(name);
                it != pythonUdfs->end()) {
              return std::make_shared<lp::PythonCallExpr>(
                  it->second.resultType, it->second.function, args);
            }
            return resolveSubscript(name, args);
          },
          std::make_shared<lp::ThrowingSqlExpressionsParser>(),
          &velox::functions::sparksql::typeCoercer(ansiEnabled)} {
  builderContext_.tableFunctions = std::move(tableFunctions);
  builderContext_.columnsById = true;
  builderContext_.standardFunctionNames =
      &sql::spark::SparkFunctions::standardFunctionNames();
  builderContext_.connectorContext = std::make_shared<
      facebook::axiom::connector::ConnectorContext>(
      /*queryId=*/"collagen",
      /*user=*/"collagen",
      facebook::axiom::connector::ConnectorProperties{},
      facebook::axiom::connector::ConnectorContext::noopStatWriterProvider(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());
}

SparkToAxiom::PlanBuilder SparkToAxiom::newBuilder() const {
  return PlanBuilder(builderContext_, /*allowAmbiguousOutputNames=*/true);
}

SparkToAxiom::Columns SparkToAxiom::columnsOf(
    const PlanBuilder& builder,
    bool hidden) {
  const auto& outputType = builder.planNode()->outputType();
  const auto names = builder.outputNames(/*includeHiddenColumns=*/true);
  const auto* mapping = builder.outputMapping();

  Columns columns;
  columns.reserve(outputType->size());
  for (uint32_t i = 0; i < outputType->size(); ++i) {
    const auto& id = outputType->nameOf(i);
    if (mapping->isHidden(id) != hidden) {
      continue;
    }
    columns.push_back(
        {.name = names[i].value_or(""),
         .id = id,
         .type = outputType->childAt(i)});
  }
  return columns;
}

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::toCols(
    const Columns& columns) {
  std::vector<ExprApi> exprs;
  exprs.reserve(columns.size());
  for (const auto& column : columns) {
    exprs.push_back(toCol(column));
  }
  return exprs;
}

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::visibleColumns() const {
  return toCols(scope_);
}

namespace {

// Returns field 'field' of struct 'expr'. Resolved by 'resolveSubscript' once
// the type of 'expr' is known.
lp::ExprApi readField(const lp::ExprApi& expr, const std::string& field) {
  return lp::Call("subscript", expr, lp::Lit(field));
}

// Returns 'column' with the struct fields the parts of a name after the first
// 'numBound' read. Spark names a field read through a name after the field.
lp::ExprApi readFields(
    lp::ExprApi column,
    std::span<const std::string> nameParts,
    size_t numBound) {
  if (numBound == nameParts.size()) {
    return column;
  }
  for (const auto& field : nameParts.subspan(numBound)) {
    column = readField(column, field);
  }
  return column.as(nameParts.back());
}

// Returns true if two fields of 'rowType' have names that match
// case-insensitively.
bool hasCaseInsensitiveDuplicates(const velox::RowType& rowType) {
  folly::F14FastSet<std::string> names;
  for (const auto& name : rowType.names()) {
    if (!names.insert(boost::algorithm::to_lower_copy(name)).second) {
      return true;
    }
  }
  return false;
}

// Returns the columns of 'scope' that one of 'outputs' has, in the order of
// 'scope'.
template <typename Columns>
Columns columnsProducedBy(
    const Columns& scope,
    const std::vector<Columns>& outputs) {
  Columns columns;
  for (const auto& column : scope) {
    const bool produced = std::ranges::any_of(outputs, [&](const auto& output) {
      return std::ranges::any_of(output, [&](const auto& outputColumn) {
        return outputColumn.id == column.id;
      });
    });
    if (produced) {
      columns.push_back(column);
    }
  }
  return columns;
}

} // namespace

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::expandStar(
    const spark::connect::Expression::UnresolvedStar& star) const {
  if (!star.has_unparsed_target()) {
    return visibleColumns();
  }

  constexpr std::string_view kStarSuffix{".*"};
  const auto& target = star.unparsed_target();
  VELOX_USER_CHECK(
      target.ends_with(kStarSuffix),
      "Star target must end with '.*': {}",
      target);
  const auto nameParts =
      splitNameParts(target.substr(0, target.size() - kStarSuffix.size()));

  if (const auto* outputs = findAlias(nameParts)) {
    auto columns = toCols(columnsProducedBy(scope_, *outputs));
    if (!columns.empty()) {
      return columns;
    }
  }
  return expandStruct(nameParts);
}

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::expandStruct(
    std::span<const std::string> nameParts) const {
  const auto bound = bindColumnOf(nameParts);
  auto type = bound.type;
  for (auto i = bound.numBound; i <= nameParts.size(); ++i) {
    VELOX_USER_CHECK(
        type->isRow(),
        "'.*' and a field read must follow a struct: {} has type {}",
        folly::join(".", nameParts.first(i)),
        type->toString());
    if (i < nameParts.size()) {
      type = type->childAt(fieldIndex(type->asRow(), nameParts[i]));
    }
  }

  const auto& rowType = type->asRow();
  VELOX_USER_CHECK(
      !hasCaseInsensitiveDuplicates(rowType),
      "'.*' of a struct with field names that differ only in capitalization "
      "is not supported: {}",
      folly::join(".", nameParts));

  const auto structExpr = readFields(bound.expr, nameParts, bound.numBound);
  std::vector<ExprApi> fields;
  fields.reserve(rowType.size());
  for (const auto& name : rowType.names()) {
    fields.push_back(readField(structExpr, name).as(name));
  }
  return fields;
}

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::translateListItem(
    const spark::connect::Expression& expression,
    SparkPlanVisitorContext& context) {
  if (expression.has_unresolved_star()) {
    return expandStar(expression.unresolved_star());
  }
  return {toExpr(expression, context)};
}

std::vector<SparkToAxiom::ExprApi> SparkToAxiom::translateList(
    const google::protobuf::RepeatedPtrField<spark::connect::Expression>&
        expressions,
    SparkPlanVisitorContext& context) {
  std::vector<ExprApi> exprs;
  exprs.reserve(expressions.size());
  for (const auto& expression : expressions) {
    std::ranges::move(
        translateListItem(expression, context), std::back_inserter(exprs));
  }
  return exprs;
}

void SparkToAxiom::recordNames(std::span<const Column> columns) {
  for (const auto& column : columns) {
    if (!column.name.empty()) {
      columnNames_[column.id] = column.name;
    }
  }
}

std::vector<std::optional<std::string>> SparkToAxiom::resultNames() const {
  const auto columns = columnsOf(*builder_, /*hidden=*/false);
  std::vector<std::optional<std::string>> names;
  names.reserve(columns.size());
  for (const auto& column : columns) {
    if (!column.name.empty()) {
      names.emplace_back(column.name);
    } else if (auto it = columnNames_.find(column.id);
               it != columnNames_.end()) {
      names.emplace_back(it->second);
    } else {
      names.emplace_back("<anonymous>");
    }
  }
  return names;
}

SparkToAxiom::ExprApi SparkToAxiom::toCol(const Column& column) {
  auto col = lp::Col(column.id);
  return column.name.empty() ? col : col.as(column.name);
}

void SparkToAxiom::finishRelation(const SparkPlanVisitorContext& context) {
  scope_ = columnsOf(*builder_, /*hidden=*/false);
  hiddenScope_ = columnsOf(*builder_, /*hidden=*/true);
  recordNames(scope_);
  recordNames(hiddenScope_);
  if (context.planId >= 0) {
    planIdOutputs_[context.planId].push_back(scope_);
    planIdHiddenOutputs_[context.planId].push_back(hiddenScope_);
  }
}

SparkToAxiom::PlanBuilder SparkToAxiom::visitInput(
    const spark::connect::Relation& relation,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(relation, context);
  VELOX_CHECK(builder_.has_value());
  auto builder = std::move(builder_.value());
  builder_.reset();
  return builder;
}

SparkToAxiom::ExprApi SparkToAxiom::toExpr(
    const spark::connect::Expression& expression,
    SparkPlanVisitorContext& context) {
  expr_.reset();
  visit(expression, context);
  VELOX_CHECK(expr_.has_value());
  auto expr = std::move(expr_.value());
  expr_.reset();
  return expr;
}

SparkToAxiom::LogicalPlanNodePtr SparkToAxiom::planNode() {
  if (plan_ == nullptr) {
    VELOX_CHECK(builder_.has_value(), "No relation was visited");
    if (isWrite_) {
      plan_ = builder_->planNode();
    } else {
      // An output node needs any hidden columns after the visible ones, which
      // a join interleaves, so the result drops them.
      builder_->dropHiddenColumns();
      plan_ = builder_->build(resultNames());
    }
  }
  return plan_;
}

std::shared_ptr<const lp::CreateTableAsStatement>
SparkToAxiom::createTableAs() {
  if (!createProperties_.has_value()) {
    return nullptr;
  }
  return std::make_shared<lp::CreateTableAsStatement>(
      planNode(), /*comment=*/std::nullopt, *createProperties_);
}

namespace {

// Splits a Spark table name, such as "t", "schema.t" or
// "`catalog`.`schema`.`t`", into its parts. A part in backticks may contain
// dots, and a doubled backtick in it is a literal backtick.
std::vector<std::string> splitTableName(std::string_view name) {
  std::vector<std::string> parts(1);
  bool quoted = false;
  for (size_t i = 0; i < name.size(); ++i) {
    const char c = name[i];
    if (c == '`' && quoted && i + 1 < name.size() && name[i + 1] == '`') {
      parts.back() += '`';
      ++i;
    } else if (c == '`') {
      quoted = !quoted;
    } else if (c == '.' && !quoted) {
      parts.emplace_back();
    } else {
      parts.back() += c;
    }
  }
  VELOX_USER_CHECK(
      !quoted, "Table name has an unterminated backtick: {}", name);
  for (const auto& part : parts) {
    VELOX_USER_CHECK(!part.empty(), "Table name has an empty part: {}", name);
  }
  VELOX_USER_CHECK_LE(
      parts.size(), 3, "Table name must have at most 3 parts: {}", name);
  return parts;
}

} // namespace

// static
SparkToAxiom::TableName SparkToAxiom::resolveTableName(
    std::string_view name,
    std::string_view catalog,
    std::string_view schema) {
  const auto parts = splitTableName(name);
  std::string resolvedCatalog{parts.size() > 2 ? parts[0] : catalog};
  const std::string resolvedSchema{
      parts.size() > 1 ? parts[parts.size() - 2] : schema};
  const auto metadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::tryGet(
          resolvedCatalog);
  VELOX_USER_CHECK_NOT_NULL(metadata, "Catalog not found: {}", resolvedCatalog);
  return {
      .catalog = std::move(resolvedCatalog),
      .schema = metadata->normalizeIdentifier(resolvedSchema),
      .table = metadata->normalizeIdentifier(parts.back()),
  };
}

void SparkToAxiom::visit(
    const spark::connect::Read_NamedTable& namedTable,
    SparkPlanVisitorContext& context) {
  const auto& identifier = namedTable.unparsed_identifier();
  const auto table = resolveTableName(identifier, catalog_, schema_);

  builder_.emplace(newBuilder());
  builder_->tableScan(
      table.catalog,
      table.schema,
      table.table,
      /*includeHiddenColumns=*/true);
  finishRelation(context);
  // A table is named t, s.t or c.s.t, s and c defaulting to the session's.
  const auto name = splitTableName(identifier).back();
  aliasOutputs_[name].push_back(scope_);
  aliasOutputs_[fmt::format("{}.{}", table.schema, name)].push_back(scope_);
  aliasOutputs_[fmt::format("{}.{}.{}", table.catalog, table.schema, name)]
      .push_back(scope_);
}

namespace {

// Returns the row type of a local relation's schema. The schema is JSON when it
// is an object, as StructType.json() writes it, and DDL otherwise. A DDL type
// that is not a struct gives one column named 'value'.
velox::RowTypePtr toRowType(std::string_view schema) {
  const std::string_view trimmed = folly::trimWhitespace(schema);
  if (trimmed.starts_with('{')) {
    auto type = velox::asRowType(SparkTypes::parseJsonType(trimmed));
    VELOX_USER_CHECK_NOT_NULL(
        type, "A JSON schema must be a struct: {}", schema);
    return type;
  }
  auto type = sql::spark::SparkSqlParser::parseSchema(trimmed);
  if (type->isRow()) {
    return velox::asRowType(type);
  }
  return velox::ROW("value", std::move(type));
}

} // namespace

void SparkToAxiom::visit(
    const spark::connect::LocalRelation& localRelation,
    SparkPlanVisitorContext& context) {
  const auto type = toRowType(localRelation.schema());

  auto vectors = ArrowIpc::deserialize(localRelation.data(), pool_);

  // An empty relation still carries its type.
  if (vectors.empty()) {
    vectors.push_back(velox::RowVector::createEmpty(type, pool_));
  }

  builder_.emplace(newBuilder());
  builder_->values(vectors);

  // The schema decides the names and types of the columns: rows that differ
  // are renamed and cast to it.
  const auto& dataType = vectors.front()->type()->asRow();
  if (dataType != *type) {
    VELOX_USER_CHECK_EQ(
        dataType.size(),
        type->size(),
        "The rows of a local relation must have as many columns as its schema");
    const auto columns = columnsOf(*builder_, /*hidden=*/false);
    std::vector<ExprApi> projections;
    projections.reserve(type->size());
    for (uint32_t i = 0; i < type->size(); ++i) {
      ExprApi column = lp::Col(columns[i].id);
      if (*dataType.childAt(i) != *type->childAt(i)) {
        column = lp::Cast(type->childAt(i), column);
      }
      projections.push_back(column.as(type->nameOf(i)));
    }
    builder_->project(projections);
  }
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Range& range,
    SparkPlanVisitorContext& context) {
  const int64_t start = range.has_start() ? range.start() : 0;
  const int64_t end = range.end();
  const int64_t step = range.step();
  VELOX_USER_CHECK_NE(step, 0, "Range step cannot be zero");

  int32_t numElements;
  if (step > 0) {
    numElements = (end > start) ? (end - start + step - 1) / step : 0;
  } else {
    numElements = (start > end) ? (start - end - step - 1) / (-step) : 0;
  }

  auto rangeVector = velox::BaseVector::create<velox::FlatVector<int64_t>>(
      velox::BIGINT(), numElements, pool_);
  int64_t value = start;
  for (int32_t i = 0; i < numElements; ++i) {
    rangeVector->set(i, value);
    value += step;
  }

  auto rowVector = std::make_shared<velox::RowVector>(
      pool_,
      velox::ROW("id", velox::BIGINT()),
      nullptr,
      numElements,
      std::vector<velox::VectorPtr>{rangeVector});

  builder_.emplace(newBuilder());
  builder_->values({rowVector});
  finishRelation(context);
}

void SparkToAxiom::visitExtension(
    const google::protobuf::Any& extension,
    SparkPlanVisitorContext& context) {
  VELOX_USER_CHECK(
      extension.Is<TableFunctionCall>(),
      "Relation extension not supported: {}",
      extension.type_url());
  TableFunctionCall call;
  VELOX_USER_CHECK(
      extension.UnpackTo(&call),
      "Relation extension must be a serialized TableFunctionCall");

  std::vector<lp::TableFunctionCall::Argument> arguments;
  arguments.reserve(call.arguments_size());
  for (const auto& argument : call.arguments()) {
    std::optional<std::string> name;
    if (argument.has_name()) {
      name = argument.name();
    }
    // Names the argument in errors: its parameter, or its position.
    const auto label = name.value_or(fmt::format("#{}", arguments.size() + 1));
    switch (argument.value_case()) {
      case TableFunctionArgument::kRelation: {
        spark::connect::Relation relation;
        VELOX_USER_CHECK(
            relation.ParseFromString(argument.relation()),
            "Table argument must be a serialized spark.connect.Relation: {}",
            label);
        arguments.push_back({
            .name = std::move(name),
            .value = [this,
                      relation = std::move(relation),
                      &context] { return visitInput(relation, context); },
        });
        break;
      }
      case TableFunctionArgument::kExpression: {
        spark::connect::Expression expression;
        VELOX_USER_CHECK(
            expression.ParseFromString(argument.expression()),
            "Constant argument must be a serialized "
            "spark.connect.Expression: {}",
            label);
        arguments.push_back({
            .name = std::move(name),
            .value = toExpr(expression, context),
        });
        break;
      }
      default:
        VELOX_USER_FAIL(
            "Argument has no value: {}. A constant argument must be sent as "
            "'expression'",
            label);
    }
  }

  // Built aside: planning a table argument visits it into 'builder_'.
  auto builder = newBuilder();
  builder.tableFunction(
      {.name = call.name(), .arguments = std::move(arguments)});
  builder_.emplace(std::move(builder));
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Join& join,
    SparkPlanVisitorContext& context) {
  auto right = visitInput(join.right(), context);
  SparkPlanVisitor::visit(join.left(), context);

  if (!join.using_columns().empty()) {
    builder_->joinUsing(
        right,
        {join.using_columns().begin(), join.using_columns().end()},
        toJoinType(join.join_type()));
    finishRelation(context);
    return;
  }

  // The condition reads columns of both inputs.
  const auto rightColumns = columnsOf(right, /*hidden=*/false);
  scope_.insert(scope_.end(), rightColumns.begin(), rightColumns.end());
  const auto rightHiddenColumns = columnsOf(right, /*hidden=*/true);
  hiddenScope_.insert(
      hiddenScope_.end(), rightHiddenColumns.begin(), rightHiddenColumns.end());

  std::optional<ExprApi> condition;
  if (join.has_join_condition()) {
    condition = toExpr(join.join_condition(), context);
  }

  builder_->join(right, condition, toJoinType(join.join_type()));
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Project& project,
    SparkPlanVisitorContext& context) {
  for (const auto& expression : project.expressions()) {
    if (!findGeneratorFunction(expression).empty()) {
      visitProjectWithGenerator(project, context);
      return;
    }
  }

  SparkPlanVisitor::visit(project.input(), context);

  auto projections = translateList(project.expressions(), context);
  lp::AggregateCalls calls;
  for (const auto& projection : projections) {
    calls.collect(projection);
  }

  // A select whose expressions contain aggregate calls aggregates the whole
  // input into one row.
  if (!calls.calls().empty()) {
    addAggregation({}, projections, calls, context);
    return;
  }

  builder_->projectWithHiddenColumns(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Filter& filter,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(filter.input(), context);
  builder_->filter(toExpr(filter.condition(), context));
  finishRelation(context);
}

namespace {

// Returns the calls collected in 'calls', named aggregate0, aggregate1 and so
// on.
std::vector<lp::ExprApi> namedCalls(const lp::AggregateCalls& calls) {
  std::vector<lp::ExprApi> named;
  named.reserve(calls.calls().size());
  for (const auto& call : calls.calls()) {
    named.emplace_back(call.expr(), fmt::format("aggregate{}", named.size()));
  }
  return named;
}

} // namespace

void SparkToAxiom::visit(
    const spark::connect::Aggregate& aggregate,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(aggregate.input(), context);

  std::vector<ExprApi> groupingKeys;
  groupingKeys.reserve(aggregate.grouping_expressions().size());
  for (const auto& expression : aggregate.grouping_expressions()) {
    groupingKeys.push_back(toExpr(expression, context));
  }

  auto expressions = translateList(aggregate.aggregate_expressions(), context);
  lp::AggregateCalls calls;
  for (const auto& expression : expressions) {
    calls.collect(expression);
  }

  addAggregation(groupingKeys, expressions, calls, context);
}

void SparkToAxiom::addAggregation(
    const std::vector<ExprApi>& groupingKeys,
    const std::vector<ExprApi>& expressions,
    const lp::AggregateCalls& calls,
    SparkPlanVisitorContext& context) {
  // When each expression is an aggregate call, the Aggregate computes them as
  // is. Otherwise, it computes the calls, and a Project the expressions over
  // the calls' results and the grouping keys.
  if (calls.calls().size() == expressions.size() &&
      std::equal(
          expressions.begin(),
          expressions.end(),
          calls.calls().begin(),
          [](const ExprApi& expression, const ExprApi& call) {
            return expression.expr().get() == call.expr().get();
          })) {
    builder_->aggregate(groupingKeys, expressions);
    finishRelation(context);
    return;
  }

  // A column of the input outside the grouping keys and the aggregate calls
  // survives the substitution below and has no value after the aggregation.
  folly::F14FastMap<std::string, std::string> inputNames;
  for (const auto* columns : {&scope_, &hiddenScope_}) {
    for (const auto& column : *columns) {
      inputNames.emplace(column.id, column.name);
    }
  }
  auto checkGrouped = [&](const velox::core::FieldAccessExpr& field) {
    if (!field.isRootColumn()) {
      return;
    }
    const auto it = inputNames.find(field.name());
    if (it != inputNames.end()) {
      VELOX_USER_FAIL(
          "Column must be an aggregate expression or appear in GROUP BY clause: {}",
          it->second);
    }
  };

  // The calls have no names, so an expression that is just a call has none in
  // the output either (D1).
  const auto& aggregates = calls.calls();
  builder_->aggregate(groupingKeys, aggregates);
  // Records the names of the grouping keys, which the Project below may repeat.
  const auto columns = columnsOf(*builder_, /*hidden=*/false);
  recordNames(std::span(columns).first(groupingKeys.size()));

  velox::core::ExprMap<velox::core::ExprPtr> inputs;
  std::vector<ExprApi> projections;
  projections.reserve(groupingKeys.size() + expressions.size());
  for (size_t i = 0; i < groupingKeys.size(); ++i) {
    projections.push_back(toCol(columns[i]));
    inputs.emplace(groupingKeys[i].expr(), projections.back().expr());
  }
  for (size_t i = 0; i < aggregates.size(); ++i) {
    inputs.emplace(
        aggregates[i].expr(),
        lp::Col(columns[groupingKeys.size() + i].id).expr());
  }
  for (const auto& expression : expressions) {
    projections.emplace_back(
        lp::IExprRewriter::replace(expression.expr(), inputs, checkGrouped),
        expression.alias());
  }
  builder_->project(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Limit& limit,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(limit.input(), context);
  builder_->limit(limit.limit());
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Offset& offset,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(offset.input(), context);
  builder_->offset(offset.offset());
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::CollectMetrics& collectMetrics,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(collectMetrics.input(), context);

  // A metric is an expression over aggregate calls, such as sum(a) * 2. The
  // calls become the observation's aggregates and the metrics its values.
  std::vector<velox::core::ExprPtr> metrics;
  metrics.reserve(collectMetrics.metrics().size());
  lp::AggregateCalls calls;
  for (const auto& metric : collectMetrics.metrics()) {
    metrics.push_back(toExpr(metric, context).expr());
    calls.collect(ExprApi(metrics.back()));
  }

  const auto aggregates = namedCalls(calls);
  velox::core::ExprMap<velox::core::ExprPtr> results;
  for (const auto& aggregate : aggregates) {
    results.emplace(aggregate.expr(), lp::Col(*aggregate.alias()).expr());
  }

  std::vector<ExprApi> values;
  values.reserve(metrics.size());
  for (const auto& metric : metrics) {
    values.emplace_back(
        lp::IExprRewriter::replace(metric, results, nullptr),
        fmt::format("metric{}", values.size()));
  }

  builder_->observe(collectMetrics.name(), aggregates, values);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::ToDF& toDF,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(toDF.input(), context);

  VELOX_USER_CHECK_EQ(
      toDF.column_names().size(), scope_.size(), "toDF must name every column");

  std::vector<ExprApi> projections;
  projections.reserve(scope_.size());
  for (size_t i = 0; i < scope_.size(); ++i) {
    projections.push_back(lp::Col(scope_[i].id).as(toDF.column_names(i)));
  }

  builder_->projectWithHiddenColumns(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::ShowString& showString,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(showString.input(), context);

  std::vector<ExprApi> projections;
  projections.reserve(scope_.size());
  for (const auto& column : scope_) {
    auto value = lp::Col(column.id);
    if (!column.type->isVarbinary()) {
      value = lp::Cast(velox::VARCHAR(), value);
    }
    projections.push_back(value.as(column.name));
  }

  builder_->project(projections);
  builder_->limit(std::max<int64_t>(showString.num_rows(), 0) + 1);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::SubqueryAlias& subqueryAlias,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(subqueryAlias.input(), context);
  finishRelation(context);
  aliasOutputs_[subqueryAlias.alias()].push_back(scope_);
}

void SparkToAxiom::visit(
    const spark::connect::WriteOperation& writeOperation,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(writeOperation.input(), context);

  VELOX_NYI_CHECK(
      writeOperation.save_type_case() == spark::connect::WriteOperation::kTable,
      "Writing to a path is not supported");
  const auto& name = writeOperation.table().table_name();
  VELOX_NYI_CHECK(
      writeOperation.table().save_method() !=
          spark::connect::WriteOperation::SaveTable::
              TABLE_SAVE_METHOD_INSERT_INTO,
      "df.write.insertInto is not supported; use df.writeTo: {}",
      name);
  VELOX_NYI_CHECK(
      writeOperation.partitioning_columns().empty(),
      "df.write.partitionBy is not supported; use df.writeTo: {}",
      name);

  std::optional<Bucketing> bucketing;
  if (writeOperation.has_bucket_by()) {
    const auto& bucketBy = writeOperation.bucket_by();
    bucketing = Bucketing{
        .columns =
            {bucketBy.bucket_column_names().begin(),
             bucketBy.bucket_column_names().end()},
        .numBuckets = bucketBy.num_buckets(),
        .sortColumns =
            {writeOperation.sort_column_names().begin(),
             writeOperation.sort_column_names().end()},
    };
  }
  VELOX_USER_CHECK(
      bucketing.has_value() || writeOperation.sort_column_names().empty(),
      "df.write.sortBy requires bucketBy: {}",
      name);

  write(
      resolveTableName(name, catalog_, schema_),
      toWriteKind(writeOperation.mode()),
      /*partitionColumns=*/{},
      bucketing,
      writeOperation.has_source()
          ? std::optional<std::string_view>(writeOperation.source())
          : std::nullopt,
      writeOperation.options());
}

// static
facebook::axiom::connector::ConnectorProperties
SparkToAxiom::connectorProperties(
    const spark::connect::Plan& plan,
    std::string_view catalog,
    std::string_view schema) {
  const auto* writeOperation = writeOperationV2(plan);
  if (writeOperation == nullptr ||
      writeOperation->mode() !=
          spark::connect::WriteOperationV2::MODE_OVERWRITE_PARTITIONS) {
    return {};
  }

  // The Hive session property insert_existing_partitions_behavior set to
  // OVERWRITE makes an insert replace the partitions it writes.
  const auto& name = writeOperation->table_name();
  const auto table = resolveTableName(name, catalog, schema);
  const facebook::axiom::connector::TablePtr existing =
      facebook::axiom::connector::ConnectorMetadataRegistry::get(table.catalog)
          ->findTable({table.schema, table.table});
  VELOX_USER_CHECK_NOT_NULL(existing, "Table not found: {}", name);
  const auto* layout =
      existing->primaryLayout()
          ->as<facebook::axiom::connector::hive::HiveTableLayout>();
  VELOX_NYI_CHECK_NOT_NULL(
      layout,
      "df.writeTo overwritePartitions into a non-Hive table is not supported: {}",
      name);
  VELOX_USER_CHECK(
      !layout->hivePartitionColumns().empty(),
      "df.writeTo overwritePartitions must write to a partitioned table: {}",
      name);
  return {
      {table.catalog,
       {{velox::connector::hive::HiveConfig::
             kInsertExistingPartitionsBehaviorSession,
         "OVERWRITE"}}},
  };
}

void SparkToAxiom::visit(
    const spark::connect::WriteOperationV2& writeOperation,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(writeOperation.input(), context);

  using spark::connect::WriteOperationV2;
  const auto& name = writeOperation.table_name();

  VELOX_NYI_CHECK(
      writeOperation.table_properties().empty(),
      "Table properties are not supported: {}",
      name);

  // Plain columns partition the table, and F.bucket(n, column) buckets it.
  std::vector<std::string> partitionColumns;
  std::optional<Bucketing> bucketing;
  for (const auto& column : writeOperation.partitioning_columns()) {
    if (column.has_unresolved_function() &&
        column.unresolved_function().function_name() == "bucket") {
      const auto& arguments = column.unresolved_function().arguments();
      VELOX_NYI_CHECK(
          !bucketing.has_value(),
          "Multiple bucket transforms are not supported: {}",
          name);
      VELOX_USER_CHECK_EQ(
          arguments.size(),
          2,
          "A bucket transform takes 2 arguments: {}",
          name);
      VELOX_USER_CHECK(
          arguments[0].has_literal(),
          "The number of buckets must be a literal: {}",
          name);
      VELOX_USER_CHECK(
          arguments[0].literal().has_integer(),
          "The number of buckets must be an integer: {}",
          name);
      VELOX_NYI_CHECK(
          arguments[1].has_unresolved_attribute(),
          "Bucketing by an expression is not supported: {}",
          name);
      bucketing = Bucketing{
          .columns =
              {arguments[1].unresolved_attribute().unparsed_identifier()},
          .numBuckets = arguments[0].literal().integer(),
      };
      continue;
    }
    VELOX_NYI_CHECK(
        column.has_unresolved_attribute(),
        "Partition transforms other than bucket are not supported: {}",
        name);
    partitionColumns.push_back(
        column.unresolved_attribute().unparsed_identifier());
  }

  const auto table = resolveTableName(name, catalog_, schema_);

  lp::WriteKind kind;
  switch (writeOperation.mode()) {
    case WriteOperationV2::MODE_CREATE:
      kind = lp::WriteKind::kCreate;
      break;
    case WriteOperationV2::MODE_APPEND:
      kind = lp::WriteKind::kInsert;
      break;
    case WriteOperationV2::MODE_OVERWRITE_PARTITIONS:
      // An insert with the session properties connectorProperties() returns.
      kind = lp::WriteKind::kInsert;
      break;
    default:
      VELOX_NYI(
          "df.writeTo mode is not supported: {}",
          WriteOperationV2::Mode_Name(writeOperation.mode()));
  }

  write(
      table,
      kind,
      partitionColumns,
      bucketing,
      writeOperation.has_provider()
          ? std::optional<std::string_view>(writeOperation.provider())
          : std::nullopt,
      writeOperation.options());
}

void SparkToAxiom::write(
    const TableName& table,
    lp::WriteKind kind,
    const std::vector<std::string>& partitionColumns,
    const std::optional<Bucketing>& bucketing,
    std::optional<std::string_view> format,
    const google::protobuf::Map<std::string, std::string>& options) {
  using facebook::axiom::connector::hive::HiveWriteOptions;
  const auto metadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::get(table.catalog);

  std::vector<std::string> columnNames;
  std::vector<ExprApi> columnExprs;
  columnNames.reserve(scope_.size());
  columnExprs.reserve(scope_.size());
  for (size_t i = 0; i < scope_.size(); ++i) {
    const auto& column = scope_[i];
    VELOX_USER_CHECK(
        !column.name.empty(),
        "A column written to a table must have a name, which an expression gets from an alias. Column: {}",
        i + 1);
    if (std::find(
            partitionColumns.begin(), partitionColumns.end(), column.name) ==
        partitionColumns.end()) {
      columnNames.push_back(metadata->normalizeIdentifier(column.name));
      columnExprs.push_back(toCol(column));
    }
  }
  // Partition, bucket and sort columns name columns of the relation written.
  auto checkColumn = [&](const std::string& name) -> const Column& {
    const Column* column = findByName(scope_, name);
    VELOX_USER_CHECK_NOT_NULL(column, "Unable to resolve reference: {}", name);
    return *column;
  };
  // Returns a table property with value 'value'.
  auto literal = [](velox::Variant value) -> lp::ExprPtr {
    auto type = value.inferType();
    return std::make_shared<lp::ConstantExpr>(
        std::move(type), std::make_shared<velox::Variant>(std::move(value)));
  };
  // Returns the table property that lists 'names'.
  auto toArray = [&](const std::vector<std::string>& names) {
    std::vector<velox::Variant> array;
    array.reserve(names.size());
    for (const auto& name : names) {
      array.emplace_back(metadata->normalizeIdentifier(name));
    }
    return literal(velox::Variant::array(array));
  };

  folly::F14FastSet<std::string_view> seen;
  for (const auto& name : partitionColumns) {
    VELOX_USER_CHECK(
        seen.insert(name).second, "Duplicate partition column: {}", name);
    columnNames.push_back(metadata->normalizeIdentifier(name));
    columnExprs.push_back(toCol(checkColumn(name)));
  }
  if (bucketing.has_value()) {
    for (const auto& name : bucketing->columns) {
      checkColumn(name);
      VELOX_USER_CHECK(
          !seen.contains(name),
          "A partition column cannot also be a bucket column: {}",
          name);
    }
    for (const auto& name : bucketing->sortColumns) {
      checkColumn(name);
    }
  }

  if (kind == lp::WriteKind::kCreate) {
    auto& properties = createProperties_.emplace();
    // Hive reads these options as arrays and numbers, not strings.
    static const folly::F14FastSet<std::string_view> kTypedOptions = {
        HiveWriteOptions::kPartitionedBy,
        HiveWriteOptions::kBucketedBy,
        HiveWriteOptions::kBucketCount,
        HiveWriteOptions::kSortedBy,
    };
    for (const auto& [key, value] : options) {
      VELOX_USER_CHECK(
          !kTypedOptions.contains(key),
          "Write option is not supported: {}",
          key);
      properties.emplace(key, literal(velox::Variant(value)));
    }
    if (!partitionColumns.empty()) {
      properties[HiveWriteOptions::kPartitionedBy] = toArray(partitionColumns);
    }
    if (bucketing.has_value()) {
      properties[HiveWriteOptions::kBucketedBy] = toArray(bucketing->columns);
      properties[HiveWriteOptions::kBucketCount] =
          literal(velox::Variant(bucketing->numBuckets));
      if (!bucketing->sortColumns.empty()) {
        properties[HiveWriteOptions::kSortedBy] =
            toArray(bucketing->sortColumns);
      }
    }
    if (format.has_value()) {
      properties[HiveWriteOptions::kFormat] =
          literal(velox::Variant(std::string(*format)));
    }
  } else {
    VELOX_NYI_CHECK(
        !bucketing.has_value(),
        "Bucketing an existing table is not supported: {}",
        table.table);
    VELOX_NYI_CHECK(
        options.empty(),
        "Write options are not supported when writing to an existing table: {}",
        table.table);
  }

  builder_->tableWrite(
      table.catalog,
      table.schema,
      table.table,
      kind,
      std::move(columnNames),
      columnExprs);
  isWrite_ = true;
}

void SparkToAxiom::visit(
    const spark::connect::Sort& sort,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(sort.input(), context);

  builder_->sort(toSortKeys(sort.order(), context));
  finishRelation(context);
}

std::vector<lp::SortKey> SparkToAxiom::toSortKeys(
    const google::protobuf::RepeatedPtrField<
        spark::connect::Expression::SortOrder>& sortOrders,
    SparkPlanVisitorContext& context) {
  std::vector<lp::SortKey> sortKeys;
  sortKeys.reserve(sortOrders.size());
  for (const auto& sortOrder : sortOrders) {
    const bool ascending = sortOrder.direction() !=
        spark::connect::Expression::SortOrder::SORT_DIRECTION_DESCENDING;
    const bool nullsFirst = sortOrder.null_ordering() ==
        spark::connect::Expression::SortOrder::SORT_NULLS_FIRST;
    sortKeys.emplace_back(
        toExpr(sortOrder.child(), context), ascending, nullsFirst);
  }
  return sortKeys;
}

void SparkToAxiom::visit(
    const spark::connect::WithColumnsRenamed& withColumnsRenamed,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(withColumnsRenamed.input(), context);

  const auto& renames = withColumnsRenamed.rename_columns_map();

  std::vector<ExprApi> projections;
  projections.reserve(scope_.size());
  for (const auto& column : scope_) {
    auto it = renames.find(column.name);
    projections.push_back(
        it == renames.end() ? toCol(column)
                            : lp::Col(column.id).as(it->second));
  }

  builder_->projectWithHiddenColumns(projections);
  finishRelation(context);
}

bool SparkToAxiom::referencesInput(
    const spark::connect::Expression::UnresolvedAttribute& attribute,
    const std::vector<std::string>& nameParts) const {
  // Returns true if one of 'outputs' has a column named 'name' that is in the
  // current input.
  auto inScope = [&](const std::vector<Columns>& outputs,
                     const std::string& name) {
    for (const auto& columns : outputs) {
      for (const auto& column : columns) {
        if (column.name == name &&
            std::ranges::any_of(scope_, [&](const auto& input) {
              return input.id == column.id;
            })) {
          return true;
        }
      }
    }
    return false;
  };

  if (attribute.has_plan_id()) {
    auto it = planIdOutputs_.find(attribute.plan_id());
    return it != planIdOutputs_.end() && inScope(it->second, nameParts[0]);
  }
  if (const auto [outputs, numQualifierParts] = findQualifier(nameParts);
      outputs != nullptr) {
    return inScope(*outputs, nameParts[numQualifierParts]);
  }
  return findByName(scope_, nameParts[0]) != nullptr;
}

void SparkToAxiom::visit(
    const spark::connect::Drop& drop,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(drop.input(), context);

  folly::F14FastSet<std::string> droppedNames{
      drop.column_names().begin(), drop.column_names().end()};
  folly::F14FastSet<std::string> droppedIds;
  for (const auto& column : drop.columns()) {
    VELOX_USER_CHECK(
        column.has_unresolved_attribute(),
        "DataFrame.drop() of an expression is not supported; pass a column "
        "name or a column reference");
    const auto& attribute = column.unresolved_attribute();
    const auto nameParts = splitNameParts(attribute.unparsed_identifier());
    if (!referencesInput(attribute, nameParts)) {
      continue;
    }
    const auto expr = toExpr(column, context).expr();
    if (expr->is(velox::core::IExpr::Kind::kFieldAccess)) {
      const auto* field = expr->as<velox::core::FieldAccessExpr>();
      if (field->isRootColumn()) {
        droppedIds.insert(field->name());
      }
    }
  }

  std::vector<ExprApi> projections;
  projections.reserve(scope_.size());
  for (const auto& column : scope_) {
    if (!droppedNames.contains(column.name) &&
        !droppedIds.contains(column.id)) {
      projections.push_back(toCol(column));
    }
  }

  builder_->projectWithHiddenColumns(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Deduplicate& deduplicate,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(deduplicate.input(), context);

  if (deduplicate.column_names().empty()) {
    builder_->aggregate(visibleColumns(), {});
    finishRelation(context);
    return;
  }

  // A name keys every column it names, as when both sides of a join have it.
  folly::F14FastMap<std::string, size_t> keyPositions;
  std::vector<ExprApi> keys;
  for (const auto& name : deduplicate.column_names()) {
    bool found = false;
    for (const auto& column : scope_) {
      if (column.name != name) {
        continue;
      }
      found = true;
      if (keyPositions.emplace(column.id, keys.size()).second) {
        keys.push_back(toCol(column));
      }
    }
    VELOX_USER_CHECK(
        found, "dropDuplicates() names a column the input lacks: {}", name);
  }

  // With every column a key, each row is its own key, as in distinct().
  if (keyPositions.size() == scope_.size()) {
    builder_->aggregate(visibleColumns(), {});
    finishRelation(context);
    return;
  }

  // The other columns of any one row of each key, as one row value.
  std::vector<ExprApi> others;
  for (const auto& column : scope_) {
    if (!keyPositions.contains(column.id)) {
      others.push_back(lp::Col(column.id));
    }
  }
  builder_->aggregate(
      keys,
      {sql::spark::SparkFunctions::call(
          "any_value", lp::Call(velox::expression::kRowConstructor, others))});

  const auto row = builder_->findOrAssignOutputNameAt(keys.size()).toCol();
  std::vector<ExprApi> projections;
  projections.reserve(scope_.size());
  int64_t fieldIndex{0};
  for (const auto& column : scope_) {
    if (auto it = keyPositions.find(column.id); it != keyPositions.end()) {
      projections.push_back(builder_->findOrAssignOutputNameAt(it->second)
                                .toCol()
                                .as(column.name));
    } else {
      projections.push_back(
          lp::Call("subscript", row, lp::Lit(++fieldIndex)).as(column.name));
    }
  }
  builder_->project(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::WithColumns& withColumns,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(withColumns.input(), context);

  // A column named like an input column replaces it in place. The others
  // follow the input columns.
  std::vector<std::pair<std::string, ExprApi>> newColumns;
  for (const auto& alias : withColumns.aliases()) {
    VELOX_USER_CHECK_EQ(
        alias.name_size(),
        1,
        "Expected exactly one name in WithColumns alias, got {}",
        alias.name_size());
    const auto& name = alias.name(0);
    newColumns.emplace_back(name, toExpr(alias.expr(), context).as(name));
  }

  std::vector<ExprApi> projections;
  projections.reserve(scope_.size() + newColumns.size());
  for (const auto& column : scope_) {
    auto it = std::find_if(
        newColumns.begin(), newColumns.end(), [&](const auto& newColumn) {
          return newColumn.first == column.name;
        });
    if (it == newColumns.end()) {
      projections.push_back(toCol(column));
    } else {
      projections.push_back(std::move(it->second));
      newColumns.erase(it);
    }
  }
  for (auto& [name, expr] : newColumns) {
    projections.push_back(std::move(expr));
  }

  builder_->projectWithHiddenColumns(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::SetOperation& setOperation,
    SparkPlanVisitorContext& context) {
  // A set operation combines the inputs' visible columns. As in Spark, its
  // output has no hidden columns, such as a table's metadata columns.
  auto left = visitInput(setOperation.left_input(), context);
  left.dropHiddenColumns();
  const auto leftColumns = columnsOf(left, /*hidden=*/false);
  auto right = visitInput(setOperation.right_input(), context);
  right.dropHiddenColumns();
  const auto rightColumns = columnsOf(right, /*hidden=*/false);

  // unionByName matches the right input's columns to the left input's by name.
  // With allowMissingColumns, a column one input lacks reads as NULL there, and
  // the right input's extra columns follow the left input's.
  if (setOperation.has_by_name() && setOperation.by_name()) {
    VELOX_USER_CHECK(
        setOperation.set_op_type() ==
            spark::connect::SetOperation::SET_OP_TYPE_UNION,
        "Only UNION can match columns by name: {}",
        spark::connect::SetOperation::SetOpType_Name(
            setOperation.set_op_type()));
    const bool allowMissingColumns = setOperation.has_allow_missing_columns() &&
        setOperation.allow_missing_columns();

    const auto findColumn = [](const Columns& columns,
                               const std::string& name) -> const Column* {
      auto it =
          std::find_if(columns.begin(), columns.end(), [&](const auto& c) {
            return c.name == name;
          });
      return it == columns.end() ? nullptr : &*it;
    };

    // The output columns: the left input's, then the right input's extra
    // ones.
    Columns outputColumns;
    for (const auto& column : leftColumns) {
      VELOX_USER_CHECK(
          allowMissingColumns || findColumn(rightColumns, column.name),
          "Column of the left input is missing from the right input: {}",
          column.name);
      outputColumns.push_back(column);
    }
    for (const auto& column : rightColumns) {
      if (!findColumn(leftColumns, column.name)) {
        VELOX_USER_CHECK(
            allowMissingColumns,
            "Column of the right input is missing from the left input: {}",
            column.name);
        outputColumns.push_back(column);
      }
    }

    // Projects 'columns' onto the output columns, by name. A column 'columns'
    // lacks reads as NULL.
    const auto projectByName = [&](const Columns& columns) {
      std::vector<ExprApi> projections;
      projections.reserve(outputColumns.size());
      for (const auto& output : outputColumns) {
        const auto* column = findColumn(columns, output.name);
        projections.push_back(
            column == nullptr ? lp::NullLit(output.type).as(output.name)
                              : lp::Col(column->id).as(output.name));
      }
      return projections;
    };

    if (outputColumns.size() > leftColumns.size()) {
      left.project(projectByName(leftColumns));
    }
    right.project(projectByName(rightColumns));
  }

  const bool isAll = setOperation.has_is_all() && setOperation.is_all();
  builder_.emplace(std::move(left));
  builder_->setOperation(
      toSetOperation(setOperation.set_op_type(), isAll), right);
  finishRelation(context);
}

namespace {

// The generator of a Project and its other expressions.
struct GeneratorProject {
  const spark::connect::Expression* generator;
  std::string generatorName;
  std::vector<const spark::connect::Expression*> otherExprs;
};

// Splits the expressions of 'project' into its one generator and the others.
GeneratorProject splitGenerator(const spark::connect::Project& project) {
  GeneratorProject result{.generator = nullptr};
  int numGenerators = 0;
  for (const auto& expression : project.expressions()) {
    auto name = findGeneratorFunction(expression);
    if (name.empty()) {
      result.otherExprs.push_back(&expression);
      continue;
    }
    ++numGenerators;
    if (result.generator == nullptr) {
      result.generator = &expression;
      result.generatorName = std::move(name);
    }
  }

  VELOX_USER_CHECK_EQ(
      numGenerators,
      1,
      "Only one generator allowed per select clause. "
      "Use separate select() calls for multiple explode operations.");
  VELOX_NYI_CHECK(
      !isOuterGenerator(result.generatorName),
      "{} is not supported yet. UnnestNode uses inner semantics "
      "(rows with empty arrays/maps are dropped). Use explode/posexplode instead.",
      result.generatorName);
  return result;
}

// Returns the columns a generator adds to the select, named as
// visitProjectWithGenerator describes, read from the output of its Unnest. The
// Unnest emits its 'numInputColumns' input columns, then the unnested columns,
// then the ordinality column, if any.
std::vector<lp::ExprApi> generatorColumns(
    const velox::RowType& outputType,
    size_t numInputColumns,
    bool isPosExplode,
    const std::vector<std::string>& aliases) {
  const auto aliasAt = [&](size_t index, std::string_view fallback) {
    return index < aliases.size() ? aliases[index] : std::string{fallback};
  };

  std::vector<lp::ExprApi> columns;
  if (isPosExplode) {
    // Spark's position is 0-based; the ordinality is 1-based.
    columns.push_back(
        lp::Call(
            "subtract",
            lp::Col(outputType.nameOf(outputType.size() - 1)),
            lp::Lit(int64_t{1}))
            .as(aliasAt(0, "pos")));
  }

  // For posexplode, the first alias names the position.
  const size_t aliasOffset = isPosExplode ? 1 : 0;
  const auto numUnnested =
      outputType.size() - numInputColumns - (isPosExplode ? 1 : 0);
  const auto unnested = [&](size_t i, std::string_view fallback) {
    return lp::Col(
               outputType.nameOf(static_cast<uint32_t>(numInputColumns + i)))
        .as(aliasAt(aliasOffset + i, fallback));
  };
  if (numUnnested == 1) {
    columns.push_back(unnested(0, "col"));
  } else {
    columns.push_back(unnested(0, "key"));
    columns.push_back(unnested(1, "value"));
  }
  return columns;
}

} // namespace

void SparkToAxiom::visitProjectWithGenerator(
    const spark::connect::Project& project,
    SparkPlanVisitorContext& context) {
  SparkPlanVisitor::visit(project.input(), context);

  const auto split = splitGenerator(project);
  const auto& generatorExpr = *split.generator;
  std::vector<std::string> aliases;
  if (generatorExpr.has_alias()) {
    aliases.assign(
        generatorExpr.alias().name().begin(),
        generatorExpr.alias().name().end());
  }
  const auto& generator = generatorExpr.has_alias()
      ? generatorExpr.alias().expr().unresolved_function()
      : generatorExpr.unresolved_function();
  VELOX_USER_CHECK_GE(
      generator.arguments().size(),
      1,
      "{} requires at least 1 argument",
      split.generatorName);

  // The other expressions, '*' included, read the input of the Unnest, whose
  // columns pass through it.
  std::vector<ExprApi> projections;
  for (const auto* expression : split.otherExprs) {
    std::ranges::move(
        translateListItem(*expression, context),
        std::back_inserter(projections));
  }

  const bool isPosExplode = split.generatorName == "posexplode";
  const auto numInputColumns = builder_->numOutput();
  builder_->unnest(
      {toExpr(generator.arguments(0), context)},
      isPosExplode ? std::make_optional(lp::Ordinality()) : std::nullopt);

  std::ranges::move(
      generatorColumns(
          *builder_->planNode()->outputType(),
          numInputColumns,
          isPosExplode,
          aliases),
      std::back_inserter(projections));
  builder_->project(projections);
  finishRelation(context);
}

void SparkToAxiom::visit(
    const spark::connect::Expression::Literal& literal,
    SparkPlanVisitorContext& /*context*/) {
  expr_ = lp::Lit(
      *SparkTypes::toVariant(literal), SparkTypes::toVeloxType(literal));
}

namespace {

// Returns true if 'nameParts' read a field of Spark's '_metadata' column, the
// metadata of the file a row comes from. A column of that name in 'columns'
// takes precedence.
template <typename Columns>
bool readsMetadataField(
    std::span<const std::string> nameParts,
    const Columns& columns) {
  constexpr std::string_view kMetadataColumn{"_metadata"};
  return nameParts.size() >= 2 && nameParts[0] == kMetadataColumn &&
      std::none_of(columns.begin(), columns.end(), [&](const auto& column) {
           return column.name == kMetadataColumn;
         });
}

} // namespace

const SparkToAxiom::Column& SparkToAxiom::bindColumn(
    std::string_view name) const {
  const Column* match = findByName(scope_, name);
  if (match == nullptr) {
    match = findByName(hiddenScope_, name);
  }
  VELOX_USER_CHECK_NOT_NULL(match, "Unable to resolve reference: {}", name);
  return *match;
}

const SparkToAxiom::Column& SparkToAxiom::bindColumn(
    std::string_view name,
    const std::vector<Columns>& outputs,
    std::string_view reference) const {
  const Column* match = findColumn(name, outputs, reference, scope_);
  VELOX_USER_CHECK_NOT_NULL(
      match, "Unable to resolve reference: {}", reference);
  return *match;
}

const std::vector<SparkToAxiom::Columns>& SparkToAxiom::planOutputs(
    int64_t planId) const {
  auto it = planIdOutputs_.find(planId);
  VELOX_USER_CHECK(
      it != planIdOutputs_.end(),
      "Unable to find Spark Connect plan id: {}",
      planId);
  return it->second;
}

const SparkToAxiom::Column* SparkToAxiom::findColumn(
    std::string_view name,
    const std::vector<Columns>& outputs,
    std::string_view reference,
    const Columns& scope) const {
  bool found = false;
  const Column* match = nullptr;
  for (const auto& columns : outputs) {
    for (const auto& column : columns) {
      if (column.name != name) {
        continue;
      }
      found = true;
      auto it = std::find_if(scope.begin(), scope.end(), [&](const auto& c) {
        return c.id == column.id;
      });
      if (it == scope.end() || (match != nullptr && match->id == column.id)) {
        continue;
      }
      VELOX_USER_CHECK_NULL(match, "Reference is ambiguous: {}", reference);
      match = &*it;
    }
  }
  if (!found) {
    return nullptr;
  }
  VELOX_USER_CHECK_NOT_NULL(
      match, "Column is not available in the current input: {}", reference);
  return match;
}

void SparkToAxiom::visit(
    const spark::connect::Expression::UnresolvedAttribute& unresolvedAttribute,
    SparkPlanVisitorContext& /*context*/) {
  const auto& text = unresolvedAttribute.unparsed_identifier();
  const auto nameParts = splitNameParts(text);

  if (unresolvedAttribute.has_plan_id()) {
    const auto planId = unresolvedAttribute.plan_id();
    const auto& outputs = planOutputs(planId);
    if (std::all_of(outputs.begin(), outputs.end(), [&](const auto& columns) {
          return readsMetadataField(nameParts, columns);
        })) {
      const auto column =
          bindMetadataField(nameParts[1], planIdHiddenOutputs_.at(planId));
      expr_ = readFields(lp::Col(column.id).as(nameParts[1]), nameParts, 2);
    } else {
      const Column* match =
          findColumn(nameParts.front(), outputs, text, scope_);
      if (match == nullptr) {
        match = findColumn(
            nameParts.front(),
            planIdHiddenOutputs_.at(planId),
            text,
            hiddenScope_);
      }
      VELOX_USER_CHECK_NOT_NULL(match, "Unable to resolve reference: {}", text);
      expr_ = readFields(toCol(*match), nameParts, 1);
    }
  } else {
    expr_ = bindName(nameParts);
  }
}

namespace {

// Returns true for count(*): count without DISTINCT of an unqualified '*'.
bool isCountStar(
    const spark::connect::Expression::UnresolvedFunction& function) {
  return boost::iequals(function.function_name(), "count") &&
      !function.is_distinct() && function.arguments().size() == 1 &&
      function.arguments(0).has_unresolved_star() &&
      !function.arguments(0).unresolved_star().has_unparsed_target();
}

} // namespace

void SparkToAxiom::visit(
    const spark::connect::Expression::UnresolvedFunction& unresolvedFunction,
    SparkPlanVisitorContext& context) {
  const auto& functionName = unresolvedFunction.function_name();

  // Spark plans count(*) as count(1).
  std::vector<ExprApi> args;
  if (isCountStar(unresolvedFunction)) {
    args.emplace_back(lp::Lit(int32_t{1}));
  } else {
    args = translateList(unresolvedFunction.arguments(), context);
  }

  auto call = sql::spark::SparkFunctions::call(functionName, std::move(args));
  expr_ = unresolvedFunction.is_distinct() ? call.distinct() : call;
}

void SparkToAxiom::visit(
    const spark::connect::Expression::Alias& alias,
    SparkPlanVisitorContext& context) {
  VELOX_USER_CHECK_EQ(
      alias.name().size(),
      1,
      "Expected exactly one alias name, got {}",
      alias.name().size());
  expr_ = toExpr(alias.expr(), context).as(*alias.name().begin());
}

void SparkToAxiom::visit(
    const spark::connect::Expression::UnresolvedStar& unresolvedStar,
    SparkPlanVisitorContext& /*context*/) {
  VELOX_USER_FAIL(
      "'*' must be an item of a select list or a function argument: {}",
      unresolvedStar.has_unparsed_target() ? unresolvedStar.unparsed_target()
                                           : "*");
}

void SparkToAxiom::visit(
    const spark::connect::Expression::UnresolvedExtractValue&
        unresolvedExtractValue,
    SparkPlanVisitorContext& context) {
  // Resolved by 'resolveSubscript' once the type of the child is known.
  auto child = toExpr(unresolvedExtractValue.child(), context);
  auto extraction = toExpr(unresolvedExtractValue.extraction(), context);
  expr_ = lp::Call("subscript", child, extraction);
}

void SparkToAxiom::visit(
    const spark::connect::Expression::Cast& cast,
    SparkPlanVisitorContext& context) {
  auto input = toExpr(cast.expr(), context);

  velox::TypePtr targetType;
  if (cast.has_type()) {
    targetType = SparkTypes::toVeloxType(cast.type());
  } else if (cast.has_type_str()) {
    targetType = sql::spark::SparkSqlParser::parseDataType(cast.type_str());
  } else {
    VELOX_FAIL("Cast expression must have either type or type_str set");
  }

  expr_ = lp::Cast(targetType, input);
}

namespace {

using BoundType = velox::core::WindowCallExpr::BoundType;
using FrameBoundary =
    spark::connect::Expression::Window::WindowFrame::FrameBoundary;

// Returns 'value' as a literal of the narrowest integer type that holds it, so
// coercion widens it to the type of the key it is added to.
lp::ExprApi narrowestIntegerLiteral(int64_t value) {
  if (value >= std::numeric_limits<int8_t>::min() &&
      value <= std::numeric_limits<int8_t>::max()) {
    return lp::Lit(static_cast<int8_t>(value));
  }
  if (value >= std::numeric_limits<int16_t>::min() &&
      value <= std::numeric_limits<int16_t>::max()) {
    return lp::Lit(static_cast<int16_t>(value));
  }
  if (value >= std::numeric_limits<int32_t>::min() &&
      value <= std::numeric_limits<int32_t>::max()) {
    return lp::Lit(static_cast<int32_t>(value));
  }
  return lp::Lit(value);
}

// Returns the type of 'boundary' and, for PRECEDING and FOLLOWING, its value:
// a number of rows, or a boundary on 'rangeKey' for a RANGE frame.
std::pair<BoundType, std::optional<lp::ExprApi>> toFrameBound(
    const FrameBoundary& boundary,
    bool isLower,
    const lp::SortKey* rangeKey) {
  switch (boundary.boundary_case()) {
    case FrameBoundary::kCurrentRow:
      return {BoundType::kCurrentRow, std::nullopt};
    case FrameBoundary::kUnbounded:
      return {
          isLower ? BoundType::kUnboundedPreceding
                  : BoundType::kUnboundedFollowing,
          std::nullopt};
    case FrameBoundary::kValue: {
      const auto& literal = boundary.value().literal();
      int64_t offset{0};
      if (literal.has_integer()) {
        offset = literal.integer();
      } else if (literal.has_long_()) {
        offset = literal.long_();
      } else {
        VELOX_NYI(
            "Window frame offsets other than INTEGER and BIGINT literals are "
            "not supported");
      }
      VELOX_USER_CHECK_NE(
          offset,
          std::numeric_limits<int64_t>::min(),
          "Window frame offset is out of range");
      if (offset == 0) {
        return {BoundType::kCurrentRow, std::nullopt};
      }
      const auto type =
          offset < 0 ? BoundType::kPreceding : BoundType::kFollowing;
      if (rangeKey == nullptr) {
        return {type, lp::Lit(offset < 0 ? -offset : offset)};
      }
      return {
          type,
          sql::spark::SparkFunctions::call(
              rangeKey->ascending ? "+" : "-",
              rangeKey->expr,
              narrowestIntegerLiteral(offset))};
    }
    default:
      VELOX_USER_FAIL("Window frame bound is not set");
  }
}

} // namespace

void SparkToAxiom::visit(
    const spark::connect::Expression::Window& window,
    SparkPlanVisitorContext& context) {
  auto function = toExpr(window.window_function(), context);

  std::vector<ExprApi> partitionKeys;
  partitionKeys.reserve(window.partition_spec().size());
  for (const auto& key : window.partition_spec()) {
    partitionKeys.push_back(toExpr(key, context));
  }

  lp::WindowSpec spec;
  spec.partitionBy(std::move(partitionKeys))
      .orderBy(toSortKeys(window.order_spec(), context));

  using WindowFrame = spark::connect::Expression::Window::WindowFrame;
  if (window.has_frame_spec()) {
    const auto& frame = window.frame_spec();
    VELOX_USER_CHECK(
        frame.frame_type() != WindowFrame::FRAME_TYPE_UNDEFINED,
        "Window frame type must be ROWS or RANGE");
    const bool isRange = frame.frame_type() == WindowFrame::FRAME_TYPE_RANGE;
    const lp::SortKey* rangeKey = nullptr;
    if (isRange && (frame.lower().has_value() || frame.upper().has_value())) {
      VELOX_USER_CHECK_EQ(
          spec.orderByKeys().size(),
          1,
          "A RANGE window frame with offsets must have exactly one ORDER BY key");
      rangeKey = &spec.orderByKeys().front();
    }
    auto [startType, startValue] =
        toFrameBound(frame.lower(), /*isLower=*/true, rangeKey);
    auto [endType, endValue] =
        toFrameBound(frame.upper(), /*isLower=*/false, rangeKey);
    if (isRange) {
      spec.range(startType, startValue, endType, endValue);
    } else {
      spec.rows(startType, startValue, endType, endValue);
    }
  }

  expr_ = function.over(spec);
}

void SparkToAxiom::visit(
    const spark::connect::CommonInlineUserDefinedFunction& function,
    SparkPlanVisitorContext& context) {
  VELOX_NYI_CHECK(
      function.has_python_udf(),
      "Java and Scala UDFs are not supported: {}",
      function.function_name());
  const auto& udf = function.python_udf();
  // PySpark's PythonEvalType.SQL_BATCHED_UDF: a function of one row's values.
  constexpr int32_t kBatchedUdf{100};
  VELOX_NYI_CHECK_EQ(
      udf.eval_type(),
      kBatchedUdf,
      "Pandas and Arrow UDFs are not supported: {}",
      function.function_name());
  VELOX_USER_CHECK(
      !pythonEnvironmentUri_.empty(),
      "Python UDFs are not supported in this deployment: {}",
      function.function_name());

  std::vector<ExprApi> args;
  args.reserve(function.arguments().size());
  for (const auto& argument : function.arguments()) {
    args.push_back(toExpr(argument, context));
  }

  // Each UDF gets a name of its own, so UDFs that share a name, as lambdas
  // do, stay apart.
  auto name = fmt::format("__python_udf_{}", pythonUdfs_->size());
  pythonUdfs_->emplace(
      name,
      PythonUdf{
          std::make_shared<lp::PythonFunction>(lp::PythonFunction{
              .name = function.function_name(),
              .pickledFunction = udf.command(),
              .environmentUri = pythonEnvironmentUri_,
              .pythonVersion = udf.python_ver(),
              .deterministic = function.deterministic(),
          }),
          SparkTypes::toVeloxType(udf.output_type())});
  expr_ = lp::Call(std::move(name), args);
}

namespace {

// Joins the name parts of a lambda variable with dots.
std::string lambdaVariableName(
    const spark::connect::Expression::UnresolvedNamedLambdaVariable& variable) {
  return folly::join(".", variable.name_parts());
}

} // namespace

void SparkToAxiom::visit(
    const spark::connect::Expression::LambdaFunction& lambdaFunction,
    SparkPlanVisitorContext& context) {
  std::vector<std::string> names;
  names.reserve(lambdaFunction.arguments().size());
  for (const auto& argument : lambdaFunction.arguments()) {
    auto name = lambdaVariableName(argument);
    names.push_back(builderContext_.nameAllocator->newName(name));
    lambdaVariables_.emplace_back(std::move(name), names.back());
  }

  auto body = toExpr(lambdaFunction.function(), context);
  lambdaVariables_.resize(lambdaVariables_.size() - names.size());

  expr_ = lp::Lambda(std::move(names), body);
}

void SparkToAxiom::visit(
    const spark::connect::Expression::UnresolvedNamedLambdaVariable&
        unresolvedNamedLambdaVariable,
    SparkPlanVisitorContext& /*context*/) {
  auto name = lambdaVariableName(unresolvedNamedLambdaVariable);
  auto it = std::find_if(
      lambdaVariables_.rbegin(),
      lambdaVariables_.rend(),
      [&](const auto& variable) { return variable.first == name; });
  VELOX_USER_CHECK(
      it != lambdaVariables_.rend(),
      "Lambda variable not found in current context: {}",
      name);
  expr_ = lp::Col(it->second);
}

const std::vector<SparkToAxiom::Columns>* SparkToAxiom::findAlias(
    std::span<const std::string> qualifier) const {
  auto it = aliasOutputs_.find(folly::join(".", qualifier));
  return it == aliasOutputs_.end() ? nullptr : &it->second;
}

std::pair<const std::vector<SparkToAxiom::Columns>*, size_t>
SparkToAxiom::findQualifier(std::span<const std::string> nameParts) const {
  // A qualifier has at most 3 parts, c.s.t.
  for (auto numQualifierParts = std::min<size_t>(3, nameParts.size() - 1);
       numQualifierParts > 0;
       --numQualifierParts) {
    if (const auto* outputs = findAlias(nameParts.first(numQualifierParts))) {
      return {outputs, numQualifierParts};
    }
  }
  return {nullptr, 0};
}

SparkToAxiom::BoundColumn SparkToAxiom::bindColumnOf(
    std::span<const std::string> nameParts) const {
  const auto boundTo = [](const Column& column, size_t numBound) {
    return BoundColumn{
        .expr = toCol(column), .type = column.type, .numBound = numBound};
  };

  if (const auto [outputs, numQualifierParts] = findQualifier(nameParts);
      outputs != nullptr) {
    const auto numBound = numQualifierParts + 1;
    return boundTo(
        bindColumn(
            nameParts[numQualifierParts],
            *outputs,
            folly::join(".", nameParts.first(numBound))),
        numBound);
  }
  if (readsMetadataField(nameParts, scope_)) {
    const auto column = bindMetadataField(nameParts[1], {hiddenScope_});
    return {
        .expr = lp::Col(column.id).as(nameParts[1]),
        .type = column.type,
        .numBound = 2};
  }
  return boundTo(bindColumn(nameParts[0]), 1);
}

SparkToAxiom::ExprApi SparkToAxiom::bindName(
    std::span<const std::string> nameParts) const {
  const auto bound = bindColumnOf(nameParts);
  return readFields(bound.expr, nameParts, bound.numBound);
}

SparkToAxiom::Column SparkToAxiom::bindMetadataField(
    const std::string& field,
    const std::vector<Columns>& candidates) const {
  // The fields of Spark's '_metadata' and the hidden columns of a Hive table
  // that hold them.
  static const folly::F14FastMap<std::string_view, std::string_view> kFields{
      {"file_path", facebook::axiom::connector::hive::HiveTable::kPath},
      {"file_size", facebook::axiom::connector::hive::HiveTable::kFileSize},
  };
  const auto it = kFields.find(field);
  VELOX_USER_CHECK(
      it != kFields.end(), "Metadata field is not supported: {}", field);
  const Column* match = nullptr;
  for (const auto& columns : candidates) {
    for (const auto& column : columns) {
      if (column.name != it->second ||
          (match != nullptr && match->id == column.id)) {
        continue;
      }
      const bool inScope = std::any_of(
          hiddenScope_.begin(), hiddenScope_.end(), [&](const auto& hidden) {
            return hidden.id == column.id;
          });
      if (inScope) {
        VELOX_USER_CHECK_NULL(match, "Metadata field is ambiguous: {}", field);
        match = &column;
      }
    }
  }
  VELOX_USER_CHECK_NOT_NULL(
      match, "Metadata field is not available in the current input: {}", field);
  return *match;
}

void SparkToAxiom::visit(
    const spark::connect::Expression::ExpressionString& expressionString,
    SparkPlanVisitorContext& /*context*/) {
  // TIMESTAMP literals without a time zone are read in UTC: Collagen has no
  // session time zone yet (GC13).
  static const sql::spark::SparkSqlParser kParser{
      *velox::tz::locateZone("UTC")};
  const sql::spark::SparkSqlParser::NameResolver nameResolver{
      .resolveName =
          [this](std::span<const std::string> nameParts) {
            return bindName(nameParts);
          },
      .newLambdaParameterName =
          [this](std::string_view name) {
            return builderContext_.nameAllocator->newName(name);
          },
  };
  expr_ = kParser.parseExpression(expressionString.expression(), nameResolver);
}

} // namespace axiom::spark_connect

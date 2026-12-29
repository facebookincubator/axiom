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
#include "axiom/logical_plan/DdlStatement.h"

#include <fmt/format.h>
#include <folly/container/F14Set.h>

#include "velox/common/base/Exceptions.h"

namespace facebook::axiom::logical_plan {

namespace {

std::optional<std::string> deserializeComment(const folly::dynamic& obj) {
  if (!obj.count("comment")) {
    return std::nullopt;
  }
  return obj["comment"].asString();
}

// Throws a user error for the first of 'properties' that does not look
// constant.
void checkProperties(const DdlProperties& properties) {
  for (const auto& [name, expr] : properties) {
    VELOX_USER_CHECK(
        expr->looksConstant(),
        "Property {} = {} is not constant",
        name,
        expr->toString());
  }
}

// Serializes 'properties' as an object from name to expression.
folly::dynamic serializeProperties(const DdlProperties& properties) {
  folly::dynamic obj = folly::dynamic::object;
  for (const auto& [name, expr] : properties) {
    obj[name] = expr->serialize();
  }
  return obj;
}

// Deserializes what serializeProperties wrote.
DdlProperties deserializeProperties(const folly::dynamic& obj, void* context) {
  DdlProperties properties;
  for (const auto& [name, expr] : obj.items()) {
    properties.emplace(
        name.asString(),
        velox::ISerializable::deserialize<Expr>(expr, context));
  }
  return properties;
}

const auto& ddlKindNames() {
  static const folly::F14FastMap<DdlKind, std::string_view> kNames = {
      {DdlKind::kCreateTable, "CREATE_TABLE"},
      {DdlKind::kCreateTableAs, "CREATE_TABLE_AS"},
      {DdlKind::kDropTable, "DROP_TABLE"},
      {DdlKind::kAddColumn, "ADD_COLUMN"},
      {DdlKind::kAddVectorIndex, "ADD_VECTOR_INDEX"},
      {DdlKind::kDropVectorIndex, "DROP_VECTOR_INDEX"},
      {DdlKind::kCreateSchema, "CREATE_SCHEMA"},
      {DdlKind::kDropSchema, "DROP_SCHEMA"},
  };
  return kNames;
}

SchemaTableName deserializeTableName(const folly::dynamic& obj) {
  return {obj["schema"].asString(), obj["table"].asString()};
}

// Returns 'plan' as the write a CreateTableAsStatement requires. A client may
// build the statement, so a plan that does not fit is a user error.
const TableWriteNode& checkCreateWrite(const LogicalPlanNodePtr& plan) {
  VELOX_USER_CHECK_NOT_NULL(plan, "CREATE TABLE AS needs a plan");
  VELOX_USER_CHECK(
      plan->is(NodeKind::kTableWrite),
      "CREATE TABLE AS plan must be a table write: {}",
      NodeKindName::toName(plan->kind()));
  const auto* write = plan->as<TableWriteNode>();
  VELOX_USER_CHECK(
      write->writeKind() == WriteKind::kCreate,
      "CREATE TABLE AS plan must create its table: {}",
      WriteKindName::toName(write->writeKind()));
  VELOX_USER_CHECK(
      !write->columnNames().empty(),
      "CREATE TABLE AS plan must write at least one column");
  return *write;
}

// Throws unless 'declaration' is one CreateTableStatement accepts.
void checkDeclaration(const TableDeclaration& declaration) {
  VELOX_USER_CHECK(
      !declaration.columns.empty(), "CREATE TABLE must declare a column");
  folly::F14FastSet<std::string_view> names;
  for (const auto& column : declaration.columns) {
    VELOX_USER_CHECK(
        names.insert(column.name).second,
        "Duplicate column name: {}",
        column.name);
    checkProperties(column.properties);
  }
  folly::F14FastSet<std::string_view> keyColumns;
  for (const auto& column : declaration.primaryKey) {
    VELOX_USER_CHECK(
        names.contains(column), "Constraint on unknown column: {}", column);
    VELOX_USER_CHECK(
        keyColumns.insert(column).second,
        "Duplicate constraint column: {}",
        column);
  }
  checkProperties(declaration.properties);
  for (const auto& index : declaration.vectorIndexes) {
    checkProperties(index.properties);
  }
}

} // namespace

folly::dynamic ColumnDeclaration::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = name;
  obj["type"] = type->serialize();
  obj["nullable"] = nullable;
  if (comment.has_value()) {
    obj["comment"] = *comment;
  }
  obj["properties"] = serializeProperties(properties);
  return obj;
}

// static
ColumnDeclaration ColumnDeclaration::deserialize(
    const folly::dynamic& obj,
    void* context) {
  return {
      .name = obj["name"].asString(),
      .type = velox::ISerializable::deserialize<velox::Type>(obj["type"]),
      .nullable = obj["nullable"].asBool(),
      .comment = deserializeComment(obj),
      .properties = deserializeProperties(obj["properties"], context),
  };
}

folly::dynamic VectorIndexDeclaration::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = name;
  obj["column"] = column;
  obj["key"] = velox::ISerializable::serialize(key);
  obj["properties"] = serializeProperties(properties);
  return obj;
}

// static
VectorIndexDeclaration VectorIndexDeclaration::deserialize(
    const folly::dynamic& obj,
    void* context) {
  return {
      .name = obj["name"].asString(),
      .column = obj["column"].asString(),
      .key = velox::ISerializable::deserialize<std::vector<std::string>>(
          obj["key"]),
      .properties = deserializeProperties(obj["properties"], context),
  };
}

velox::RowTypePtr TableDeclaration::rowType() const {
  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  names.reserve(columns.size());
  types.reserve(columns.size());
  for (const auto& column : columns) {
    names.push_back(column.name);
    types.push_back(column.type);
  }
  return velox::ROW(std::move(names), std::move(types));
}

folly::dynamic TableDeclaration::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  folly::dynamic columnsArray = folly::dynamic::array;
  for (const auto& column : columns) {
    columnsArray.push_back(column.serialize());
  }
  obj["columns"] = std::move(columnsArray);
  if (comment.has_value()) {
    obj["comment"] = *comment;
  }
  obj["properties"] = serializeProperties(properties);
  obj["primaryKey"] = velox::ISerializable::serialize(primaryKey);
  folly::dynamic indexes = folly::dynamic::array;
  for (const auto& index : vectorIndexes) {
    indexes.push_back(index.serialize());
  }
  obj["vectorIndexes"] = std::move(indexes);
  return obj;
}

// static
TableDeclaration TableDeclaration::deserialize(
    const folly::dynamic& obj,
    void* context) {
  TableDeclaration declaration{
      .comment = deserializeComment(obj),
      .properties = deserializeProperties(obj["properties"], context),
      .primaryKey = velox::ISerializable::deserialize<std::vector<std::string>>(
          obj["primaryKey"]),
  };
  for (const auto& column : obj["columns"]) {
    declaration.columns.push_back(
        ColumnDeclaration::deserialize(column, context));
  }
  for (const auto& index : obj["vectorIndexes"]) {
    declaration.vectorIndexes.push_back(
        VectorIndexDeclaration::deserialize(index, context));
  }
  return declaration;
}

AXIOM_DEFINE_ENUM_NAME(DdlKind, ddlKindNames);

// static
void DdlStatement::registerSerDe() {
  auto& registry = velox::DeserializationWithContextRegistryForSharedPtr();
  registry.Register("CreateTableStatement", CreateTableStatement::create);
  registry.Register("CreateTableAsStatement", CreateTableAsStatement::create);
  registry.Register("DropTableStatement", DropTableStatement::create);
  registry.Register("AddColumnStatement", AddColumnStatement::create);
  registry.Register("AddVectorIndexStatement", AddVectorIndexStatement::create);
  registry.Register(
      "DropVectorIndexStatement", DropVectorIndexStatement::create);
  registry.Register("CreateSchemaStatement", CreateSchemaStatement::create);
  registry.Register("DropSchemaStatement", DropSchemaStatement::create);
}

folly::dynamic DdlStatement::serializeBase(std::string_view name) const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = name;
  obj["connectorId"] = connectorId_;
  return obj;
}

folly::dynamic SchemaDdlStatement::serializeBase(std::string_view name) const {
  auto obj = DdlStatement::serializeBase(name);
  obj["schemaName"] = schemaName_;
  return obj;
}

folly::dynamic TableDdlStatement::serializeBase(std::string_view name) const {
  auto obj = DdlStatement::serializeBase(name);
  obj["schema"] = tableName_.schema;
  obj["table"] = tableName_.table;
  return obj;
}

CreateTableStatement::CreateTableStatement(
    std::string connectorId,
    SchemaTableName tableName,
    TableDeclaration declaration,
    bool ifNotExists)
    : TableDdlStatement(
          DdlKind::kCreateTable,
          std::move(connectorId),
          std::move(tableName)),
      declaration_{std::move(declaration)},
      ifNotExists_{ifNotExists} {
  checkDeclaration(declaration_);
}

std::string CreateTableStatement::toString() const {
  return fmt::format(
      "CREATE TABLE {}{}.{}",
      ifNotExists_ ? "IF NOT EXISTS " : "",
      connectorId(),
      tableName());
}

folly::dynamic CreateTableStatement::serialize() const {
  auto obj = serializeBase("CreateTableStatement");
  obj["declaration"] = declaration_.serialize();
  obj["ifNotExists"] = ifNotExists_;
  return obj;
}

// static
DdlStatementPtr CreateTableStatement::create(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<CreateTableStatement>(
      obj["connectorId"].asString(),
      deserializeTableName(obj),
      TableDeclaration::deserialize(obj["declaration"], context),
      obj["ifNotExists"].asBool());
}

CreateTableAsStatement::CreateTableAsStatement(
    LogicalPlanNodePtr plan,
    std::optional<std::string> comment,
    DdlProperties properties)
    : TableDdlStatement(
          DdlKind::kCreateTableAs,
          checkCreateWrite(plan).connectorId(),
          checkCreateWrite(plan).tableName()),
      plan_{std::move(plan)},
      comment_{std::move(comment)},
      properties_{std::move(properties)} {
  checkProperties(properties_);
}

velox::RowTypePtr CreateTableAsStatement::rowType() const {
  const auto& write = *plan_->as<TableWriteNode>();
  const auto& columnNames = write.columnNames();
  std::vector<velox::TypePtr> columnTypes;
  columnTypes.reserve(columnNames.size());
  for (const auto& expression : write.columnExpressions()) {
    columnTypes.push_back(expression->type());
  }
  return velox::ROW(
      std::vector<std::string>{columnNames.begin(), columnNames.end()},
      std::move(columnTypes));
}

std::string CreateTableAsStatement::toString() const {
  return fmt::format("CREATE TABLE {}.{} AS", connectorId(), tableName());
}

folly::dynamic CreateTableAsStatement::serialize() const {
  // The plan carries the connector and table, so the table name is not
  // serialized.
  auto obj = DdlStatement::serializeBase("CreateTableAsStatement");
  obj["plan"] = plan_->serialize();
  if (comment_.has_value()) {
    obj["comment"] = *comment_;
  }
  obj["properties"] = serializeProperties(properties_);
  return obj;
}

// static
DdlStatementPtr CreateTableAsStatement::create(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<CreateTableAsStatement>(
      velox::ISerializable::deserialize<LogicalPlanNode>(obj["plan"], context),
      deserializeComment(obj),
      deserializeProperties(obj["properties"], context));
}

DropTableStatement::DropTableStatement(
    std::string connectorId,
    SchemaTableName tableName,
    bool ifExists)
    : TableDdlStatement(
          DdlKind::kDropTable,
          std::move(connectorId),
          std::move(tableName)),
      ifExists_{ifExists} {}

std::string DropTableStatement::toString() const {
  return fmt::format(
      "DROP TABLE {}{}.{}",
      ifExists_ ? "IF EXISTS " : "",
      connectorId(),
      tableName());
}

folly::dynamic DropTableStatement::serialize() const {
  auto obj = serializeBase("DropTableStatement");
  obj["ifExists"] = ifExists_;
  return obj;
}

// static
DdlStatementPtr DropTableStatement::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  return std::make_shared<DropTableStatement>(
      obj["connectorId"].asString(),
      deserializeTableName(obj),
      obj["ifExists"].asBool());
}

AddColumnStatement::AddColumnStatement(
    std::string connectorId,
    SchemaTableName tableName,
    ColumnDeclaration column,
    bool ifTableExists,
    bool ifNotExists)
    : TableDdlStatement(
          DdlKind::kAddColumn,
          std::move(connectorId),
          std::move(tableName)),
      column_{std::move(column)},
      ifTableExists_{ifTableExists},
      ifNotExists_{ifNotExists} {
  checkProperties(column_.properties);
}

std::string AddColumnStatement::toString() const {
  return fmt::format(
      "ALTER TABLE {}{}.{} ADD COLUMN {}{} {}",
      ifTableExists_ ? "IF EXISTS " : "",
      connectorId(),
      tableName(),
      ifNotExists_ ? "IF NOT EXISTS " : "",
      column_.name,
      column_.type->toString());
}

folly::dynamic AddColumnStatement::serialize() const {
  auto obj = serializeBase("AddColumnStatement");
  obj["column"] = column_.serialize();
  obj["ifTableExists"] = ifTableExists_;
  obj["ifNotExists"] = ifNotExists_;
  return obj;
}

// static
DdlStatementPtr AddColumnStatement::create(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<AddColumnStatement>(
      obj["connectorId"].asString(),
      deserializeTableName(obj),
      ColumnDeclaration::deserialize(obj["column"], context),
      obj["ifTableExists"].asBool(),
      obj["ifNotExists"].asBool());
}

AddVectorIndexStatement::AddVectorIndexStatement(
    std::string connectorId,
    SchemaTableName tableName,
    VectorIndexDeclaration index,
    bool ifTableExists,
    bool ifNotExists)
    : TableDdlStatement(
          DdlKind::kAddVectorIndex,
          std::move(connectorId),
          std::move(tableName)),
      index_{std::move(index)},
      ifTableExists_{ifTableExists},
      ifNotExists_{ifNotExists} {
  checkProperties(index_.properties);
}

std::string AddVectorIndexStatement::toString() const {
  return fmt::format(
      "ALTER TABLE {}{}.{} ADD VECTOR INDEX {}{}",
      ifTableExists_ ? "IF EXISTS " : "",
      connectorId(),
      tableName(),
      ifNotExists_ ? "IF NOT EXISTS " : "",
      index_.name);
}

folly::dynamic AddVectorIndexStatement::serialize() const {
  auto obj = serializeBase("AddVectorIndexStatement");
  obj["index"] = index_.serialize();
  obj["ifTableExists"] = ifTableExists_;
  obj["ifNotExists"] = ifNotExists_;
  return obj;
}

// static
DdlStatementPtr AddVectorIndexStatement::create(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<AddVectorIndexStatement>(
      obj["connectorId"].asString(),
      deserializeTableName(obj),
      VectorIndexDeclaration::deserialize(obj["index"], context),
      obj["ifTableExists"].asBool(),
      obj["ifNotExists"].asBool());
}

DropVectorIndexStatement::DropVectorIndexStatement(
    std::string connectorId,
    SchemaTableName tableName,
    std::string indexName,
    bool ifTableExists,
    bool ifExists)
    : TableDdlStatement(
          DdlKind::kDropVectorIndex,
          std::move(connectorId),
          std::move(tableName)),
      indexName_{std::move(indexName)},
      ifTableExists_{ifTableExists},
      ifExists_{ifExists} {}

std::string DropVectorIndexStatement::toString() const {
  return fmt::format(
      "ALTER TABLE {}{}.{} DROP VECTOR INDEX {}{}",
      ifTableExists_ ? "IF EXISTS " : "",
      connectorId(),
      tableName(),
      ifExists_ ? "IF EXISTS " : "",
      indexName_);
}

folly::dynamic DropVectorIndexStatement::serialize() const {
  auto obj = serializeBase("DropVectorIndexStatement");
  obj["indexName"] = indexName_;
  obj["ifTableExists"] = ifTableExists_;
  obj["ifExists"] = ifExists_;
  return obj;
}

// static
DdlStatementPtr DropVectorIndexStatement::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  return std::make_shared<DropVectorIndexStatement>(
      obj["connectorId"].asString(),
      deserializeTableName(obj),
      obj["indexName"].asString(),
      obj["ifTableExists"].asBool(),
      obj["ifExists"].asBool());
}

CreateSchemaStatement::CreateSchemaStatement(
    std::string connectorId,
    std::string schemaName,
    DdlProperties properties,
    bool ifNotExists)
    : SchemaDdlStatement(
          DdlKind::kCreateSchema,
          std::move(connectorId),
          std::move(schemaName)),
      properties_{std::move(properties)},
      ifNotExists_{ifNotExists} {
  checkProperties(properties_);
}

std::string CreateSchemaStatement::toString() const {
  return fmt::format(
      "CREATE SCHEMA {}{}.{}",
      ifNotExists_ ? "IF NOT EXISTS " : "",
      connectorId(),
      schemaName());
}

folly::dynamic CreateSchemaStatement::serialize() const {
  auto obj = serializeBase("CreateSchemaStatement");
  obj["properties"] = serializeProperties(properties_);
  obj["ifNotExists"] = ifNotExists_;
  return obj;
}

// static
DdlStatementPtr CreateSchemaStatement::create(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<CreateSchemaStatement>(
      obj["connectorId"].asString(),
      obj["schemaName"].asString(),
      deserializeProperties(obj["properties"], context),
      obj["ifNotExists"].asBool());
}

DropSchemaStatement::DropSchemaStatement(
    std::string connectorId,
    std::string schemaName,
    bool ifExists)
    : SchemaDdlStatement(
          DdlKind::kDropSchema,
          std::move(connectorId),
          std::move(schemaName)),
      ifExists_{ifExists} {}

std::string DropSchemaStatement::toString() const {
  return fmt::format(
      "DROP SCHEMA {}{}.{}",
      ifExists_ ? "IF EXISTS " : "",
      connectorId(),
      schemaName());
}

folly::dynamic DropSchemaStatement::serialize() const {
  auto obj = serializeBase("DropSchemaStatement");
  obj["ifExists"] = ifExists_;
  return obj;
}

// static
DdlStatementPtr DropSchemaStatement::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  return std::make_shared<DropSchemaStatement>(
      obj["connectorId"].asString(),
      obj["schemaName"].asString(),
      obj["ifExists"].asBool());
}

} // namespace facebook::axiom::logical_plan

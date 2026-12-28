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

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/json/dynamic.h>

#include "axiom/common/CatalogSchemaTableName.h"
#include "axiom/common/Enums.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "velox/common/serialization/Serializable.h"

namespace facebook::axiom::logical_plan {

/// Properties of a table, column, vector index or schema, by name. Each value
/// is a constant expression, such as ARRAY['ds'], evaluated when the statement
/// that declares it runs. Names and values are the connector's.
using DdlProperties = folly::F14FastMap<std::string, ExprPtr>;

/// A column CREATE TABLE or ADD COLUMN declares: a connector::ColumnDefinition
/// whose properties are unevaluated.
struct ColumnDeclaration {
  /// The column's name.
  std::string name;

  /// The column's type.
  velox::TypePtr type;

  /// False for a column declared NOT NULL.
  bool nullable{true};

  /// The column's description. Nullopt when the statement declares none.
  std::optional<std::string> comment;

  /// The column's properties.
  DdlProperties properties;

  folly::dynamic serialize() const;

  static ColumnDeclaration deserialize(
      const folly::dynamic& obj,
      void* context);
};

/// A vector index CREATE TABLE or ADD VECTOR INDEX declares: a
/// connector::VectorIndexDefinition whose properties are unevaluated.
struct VectorIndexDeclaration {
  /// The index's name, unique within its table.
  std::string name;

  /// The ARRAY(REAL) column the index indexes.
  std::string column;

  /// The columns a search returns for each match. Empty: the table's primary
  /// key.
  std::vector<std::string> key;

  /// The index's properties.
  DdlProperties properties;

  folly::dynamic serialize() const;

  static VectorIndexDeclaration deserialize(
      const folly::dynamic& obj,
      void* context);
};

/// What CREATE TABLE declares about a new table: a connector::TableDefinition
/// whose properties, and its columns' and vector indexes' properties, are
/// unevaluated.
///
///   TableDeclaration declaration{
///       .columns = {{.name = "id", .type = BIGINT()}},
///       .properties =
///           {{"format",
///             std::make_shared<ConstantExpr>(
///                 VARCHAR(), std::make_shared<Variant>("DWRF"))}},
///   };
struct TableDeclaration {
  /// The table's columns, in order.
  std::vector<ColumnDeclaration> columns;

  /// The table's description. Nullopt when the statement declares none.
  std::optional<std::string> comment;

  /// The table's properties: partitioning, format and the like.
  DdlProperties properties;

  /// The primary key's columns. Empty: the table has no primary key.
  std::vector<std::string> primaryKey;

  /// The table's vector indexes.
  std::vector<VectorIndexDeclaration> vectorIndexes;

  /// Returns the names and types of the columns.
  velox::RowTypePtr rowType() const;

  folly::dynamic serialize() const;

  static TableDeclaration deserialize(const folly::dynamic& obj, void* context);
};

/// The kinds of DDL (data definition language) statements: statements that
/// create, alter or drop tables and schemas.
enum class DdlKind {
  kCreateTable,
  kCreateTableAs,
  kDropTable,
  kAddColumn,
  kAddVectorIndex,
  kDropVectorIndex,
  kCreateSchema,
  kDropSchema,
};

AXIOM_DECLARE_ENUM_NAME(DdlKind);

/// A dialect-agnostic DDL statement, such as CREATE TABLE or DROP SCHEMA. A
/// logical plan describes a query; a DdlStatement describes a change to a
/// table or schema. Unlike a query, a DDL statement acts on a single catalog,
/// so a single connector runs it. Properties are unevaluated constant
/// expressions. A front end, such as the Presto parser, produces a statement;
/// DdlExecutor runs it.
///
///   auto statement = std::make_shared<DropTableStatement>(
///       "hive", SchemaTableName{"default", "t"}, /*ifExists=*/true);
///   co_await DdlExecutor::co_execute(*statement, *connectorContext, queryCtx);
///
/// A CreateTableAsStatement embeds the logical plan that writes the table; a
/// logical plan never embeds a statement.
class DdlStatement : public velox::ISerializable {
 public:
  DdlKind kind() const {
    return kind_;
  }

  /// The connector the statement runs against.
  std::string_view connectorId() const {
    return connectorId_;
  }

  /// Returns a one-line description, such as "DROP TABLE IF EXISTS hive.s.t".
  virtual std::string toString() const = 0;

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Registers every statement's deserializer.
  static void registerSerDe();

 protected:
  DdlStatement(DdlKind kind, std::string connectorId)
      : kind_{kind}, connectorId_{std::move(connectorId)} {}

  // Returns the fields every statement serializes, under 'name'.
  folly::dynamic serializeBase(std::string_view name) const;

 private:
  const DdlKind kind_;
  const std::string connectorId_;
};

using DdlStatementPtr = std::shared_ptr<const DdlStatement>;

/// A statement on one table.
class TableDdlStatement : public DdlStatement {
 public:
  const SchemaTableName& tableName() const {
    return tableName_;
  }

  /// Returns the table the statement creates, drops or alters, with its
  /// catalog.
  CatalogSchemaTableName targetTable() const {
    return CatalogSchemaTableName{std::string(connectorId()), tableName_};
  }

 protected:
  TableDdlStatement(
      DdlKind kind,
      std::string connectorId,
      SchemaTableName tableName)
      : DdlStatement(kind, std::move(connectorId)),
        tableName_{std::move(tableName)} {}

  // Returns the fields every table statement serializes, under 'name': those
  // of DdlStatement::serializeBase plus the table name.
  folly::dynamic serializeBase(std::string_view name) const;

 private:
  const SchemaTableName tableName_;
};

/// A statement on one schema.
class SchemaDdlStatement : public DdlStatement {
 public:
  std::string_view schemaName() const {
    return schemaName_;
  }

 protected:
  SchemaDdlStatement(
      DdlKind kind,
      std::string connectorId,
      std::string schemaName)
      : DdlStatement(kind, std::move(connectorId)),
        schemaName_{std::move(schemaName)} {}

  // Returns the fields every schema statement serializes, under 'name': those
  // of DdlStatement::serializeBase plus the schema name.
  folly::dynamic serializeBase(std::string_view name) const;

 private:
  const std::string schemaName_;
};

/// CREATE TABLE: creates an empty table as 'declaration' declares.
class CreateTableStatement : public TableDdlStatement {
 public:
  /// @param declaration The table's declaration. Throws unless:
  ///   - It declares at least one column.
  ///   - Column names are unique.
  ///   - Each primary key column is a column, once.
  ///   - Every property looks constant.
  /// @param ifNotExists When a table of the same name exists: true leaves it
  /// alone, false fails.
  CreateTableStatement(
      std::string connectorId,
      SchemaTableName tableName,
      TableDeclaration declaration,
      bool ifNotExists);

  const TableDeclaration& declaration() const {
    return declaration_;
  }

  bool ifNotExists() const {
    return ifNotExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const TableDeclaration declaration_;
  const bool ifNotExists_;
};

/// CREATE TABLE AS SELECT: creates a table and fills it with a query's rows.
/// 'plan' is a TableWriteNode of kind kCreate; its connector, table and
/// columns are the new table's. The statement carries what else the table
/// declares.
class CreateTableAsStatement : public TableDdlStatement {
 public:
  /// @param plan A TableWriteNode of kind kCreate.
  /// @param comment The table's description. Nullopt when the statement
  /// declares none.
  /// @param properties The table's properties. Throws a user error if one
  /// does not look constant.
  CreateTableAsStatement(
      LogicalPlanNodePtr plan,
      std::optional<std::string> comment,
      DdlProperties properties);

  /// Returns the plan that writes the table, a TableWriteNode of kind kCreate.
  const LogicalPlanNodePtr& plan() const {
    return plan_;
  }

  const std::optional<std::string>& comment() const {
    return comment_;
  }

  const DdlProperties& properties() const {
    return properties_;
  }

  /// Returns the names and types of the columns the write writes, which are the
  /// table's.
  velox::RowTypePtr rowType() const;

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const LogicalPlanNodePtr plan_;
  const std::optional<std::string> comment_;
  const DdlProperties properties_;
};

/// DROP TABLE.
class DropTableStatement : public TableDdlStatement {
 public:
  /// @param ifExists When the table does not exist: true does nothing, false
  /// fails.
  DropTableStatement(
      std::string connectorId,
      SchemaTableName tableName,
      bool ifExists);

  bool ifExists() const {
    return ifExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const bool ifExists_;
};

/// ALTER TABLE ADD COLUMN.
class AddColumnStatement : public TableDdlStatement {
 public:
  /// @param column The column to add. Throws a user error if one of its
  /// properties does not look constant.
  /// @param ifTableExists When the table does not exist: true does nothing,
  /// false fails.
  /// @param ifNotExists When the column exists: true does nothing, false
  /// fails.
  AddColumnStatement(
      std::string connectorId,
      SchemaTableName tableName,
      ColumnDeclaration column,
      bool ifTableExists,
      bool ifNotExists);

  const ColumnDeclaration& column() const {
    return column_;
  }

  bool ifTableExists() const {
    return ifTableExists_;
  }

  bool ifNotExists() const {
    return ifNotExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const ColumnDeclaration column_;
  const bool ifTableExists_;
  const bool ifNotExists_;
};

/// ALTER TABLE ADD VECTOR INDEX.
class AddVectorIndexStatement : public TableDdlStatement {
 public:
  /// @param index The index to add. Throws a user error if one of its
  /// properties does not look constant.
  /// @param ifTableExists When the table does not exist: true does nothing,
  /// false fails.
  /// @param ifNotExists When the index exists: true does nothing, false
  /// fails.
  AddVectorIndexStatement(
      std::string connectorId,
      SchemaTableName tableName,
      VectorIndexDeclaration index,
      bool ifTableExists,
      bool ifNotExists);

  const VectorIndexDeclaration& index() const {
    return index_;
  }

  bool ifTableExists() const {
    return ifTableExists_;
  }

  bool ifNotExists() const {
    return ifNotExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const VectorIndexDeclaration index_;
  const bool ifTableExists_;
  const bool ifNotExists_;
};

/// ALTER TABLE DROP VECTOR INDEX.
class DropVectorIndexStatement : public TableDdlStatement {
 public:
  /// @param ifTableExists When the table does not exist: true does nothing,
  /// false fails.
  /// @param ifExists When the index does not exist: true does nothing,
  /// false fails.
  DropVectorIndexStatement(
      std::string connectorId,
      SchemaTableName tableName,
      std::string indexName,
      bool ifTableExists,
      bool ifExists);

  std::string_view indexName() const {
    return indexName_;
  }

  bool ifTableExists() const {
    return ifTableExists_;
  }

  bool ifExists() const {
    return ifExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const std::string indexName_;
  const bool ifTableExists_;
  const bool ifExists_;
};

/// CREATE SCHEMA.
class CreateSchemaStatement : public SchemaDdlStatement {
 public:
  /// @param properties The schema's properties. Throws a user error if one
  /// does not look constant.
  /// @param ifNotExists When the schema exists: true leaves it alone, false
  /// fails.
  CreateSchemaStatement(
      std::string connectorId,
      std::string schemaName,
      DdlProperties properties,
      bool ifNotExists);

  const DdlProperties& properties() const {
    return properties_;
  }

  bool ifNotExists() const {
    return ifNotExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const DdlProperties properties_;
  const bool ifNotExists_;
};

/// DROP SCHEMA.
class DropSchemaStatement : public SchemaDdlStatement {
 public:
  /// @param ifExists When the schema does not exist: true does nothing, false
  /// fails.
  DropSchemaStatement(
      std::string connectorId,
      std::string schemaName,
      bool ifExists);

  bool ifExists() const {
    return ifExists_;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static DdlStatementPtr create(const folly::dynamic& obj, void* context);

 private:
  const bool ifExists_;
};

} // namespace facebook::axiom::logical_plan

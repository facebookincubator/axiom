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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "velox/common/base/tests/GTestUtils.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

class DdlStatementTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    Type::registerSerDe();
    Expr::registerSerDe();
    LogicalPlanNode::registerSerDe();
    DdlStatement::registerSerDe();
  }

  void SetUp() override {
    pool_ = memory::memoryManager()->addLeafPool();
  }

  static ExprPtr literal(Variant value) {
    auto type = value.inferType();
    return std::make_shared<ConstantExpr>(
        std::move(type), std::make_shared<Variant>(std::move(value)));
  }

  // Returns a write that creates hive.s.t with columns a BIGINT, ds VARCHAR.
  static LogicalPlanNodePtr createWrite() {
    auto input =
        PlanBuilder(DuckSql::context())
            .values(
                ROW({{"x", BIGINT()}, {"y", VARCHAR()}}),
                std::vector<Variant>{Variant::row({1LL, "2026-01-01"})})
            .build();
    return std::make_shared<TableWriteNode>(
        "write",
        input,
        "hive",
        SchemaTableName{"s", "t"},
        WriteKind::kCreate,
        std::vector<std::string>{"a", "ds"},
        std::vector<ExprPtr>{
            std::make_shared<InputReferenceExpr>(BIGINT(), "x"),
            std::make_shared<InputReferenceExpr>(VARCHAR(), "y")});
  }

  std::shared_ptr<memory::MemoryPool> pool_;
};

// Every statement deserializes to one that serializes the same.
TEST_F(DdlStatementTest, serde) {
  const DdlProperties properties{
      {"partitioned_by", literal(Variant::array({"ds"}))}};
  const TableDeclaration declaration{
      .columns =
          {{.name = "id", .type = BIGINT(), .nullable = false},
           {.name = "v",
            .type = ARRAY(REAL()),
            .comment = "embedding",
            .properties = {{"encoding", literal("flat")}}}},
      .comment = "events",
      .properties = properties,
      .primaryKey = {"id"},
      .vectorIndexes = {{.name = "idx", .column = "v", .key = {"id"}}},
  };
  const SchemaTableName table{"s", "t"};

  const std::vector<DdlStatementPtr> statements{
      std::make_shared<CreateTableStatement>(
          "hive", table, declaration, /*ifNotExists=*/true),
      std::make_shared<CreateTableAsStatement>(
          createWrite(), "events", properties),
      std::make_shared<DropTableStatement>("hive", table, /*ifExists=*/true),
      std::make_shared<AddColumnStatement>(
          "hive",
          table,
          ColumnDeclaration{.name = "c", .type = VARCHAR()},
          /*ifTableExists=*/false,
          /*ifNotExists=*/true),
      std::make_shared<AddVectorIndexStatement>(
          "hive",
          table,
          VectorIndexDeclaration{.name = "idx", .column = "v"},
          /*ifTableExists=*/true,
          /*ifNotExists=*/false),
      std::make_shared<DropVectorIndexStatement>(
          "hive", table, "idx", /*ifTableExists=*/false, /*ifExists=*/true),
      std::make_shared<CreateSchemaStatement>(
          "hive", "s", properties, /*ifNotExists=*/true),
      std::make_shared<DropSchemaStatement>("hive", "s", /*ifExists=*/false),
  };

  for (const auto& statement : statements) {
    SCOPED_TRACE(DdlKindName::toName(statement->kind()));
    const auto serialized = statement->serialize();
    const auto deserialized =
        ISerializable::deserialize<DdlStatement>(serialized, pool_.get());
    ASSERT_NE(deserialized, nullptr);
    EXPECT_EQ(deserialized->kind(), statement->kind());
    EXPECT_EQ(deserialized->serialize(), serialized);
  }
}

// A create-as statement takes its table and columns from its write.
TEST_F(DdlStatementTest, createTableAs) {
  const CreateTableAsStatement statement(
      createWrite(),
      "events",
      {{"partitioned_by", literal(Variant::array({"ds"}))}});

  EXPECT_EQ(
      statement.targetTable(),
      (CatalogSchemaTableName{"hive", SchemaTableName{"s", "t"}}));

  EXPECT_EQ(*statement.rowType(), *ROW({{"a", BIGINT()}, {"ds", VARCHAR()}}));
  EXPECT_EQ(statement.comment(), "events");
  EXPECT_EQ(
      *statement.properties().at("partitioned_by")->as<ConstantExpr>()->value(),
      Variant::array({"ds"}));

  auto insert = std::make_shared<TableWriteNode>(
      "write",
      createWrite()->onlyInput(),
      "hive",
      SchemaTableName{"s", "t"},
      WriteKind::kInsert,
      std::vector<std::string>{"a"},
      std::vector<ExprPtr>{
          std::make_shared<InputReferenceExpr>(BIGINT(), "x")});
  VELOX_ASSERT_THROW(
      CreateTableAsStatement(insert, std::nullopt, {}),
      "CREATE TABLE AS plan must create its table: INSERT");

  auto noColumns = std::make_shared<TableWriteNode>(
      "write",
      createWrite()->onlyInput(),
      "hive",
      SchemaTableName{"s", "t"},
      WriteKind::kCreate,
      std::vector<std::string>{},
      std::vector<ExprPtr>{});
  VELOX_ASSERT_THROW(
      CreateTableAsStatement(noColumns, std::nullopt, {}),
      "CREATE TABLE AS plan must write at least one column");
}

// Declarations are checked when a statement is made.
TEST_F(DdlStatementTest, checks) {
  const SchemaTableName table{"s", "t"};
  auto create = [&](TableDeclaration declaration) {
    return CreateTableStatement(
        "hive", table, std::move(declaration), /*ifNotExists=*/false);
  };

  VELOX_ASSERT_THROW(
      create(
          {.columns =
               {{.name = "a", .type = BIGINT()},
                {.name = "a", .type = VARCHAR()}}}),
      "Duplicate column name: a");
  VELOX_ASSERT_THROW(
      create(
          {.columns = {{.name = "a", .type = BIGINT()}}, .primaryKey = {"b"}}),
      "Constraint on unknown column: b");
  VELOX_ASSERT_THROW(
      create({
          .columns = {{.name = "a", .type = BIGINT()}},
          .properties =
              {{"format", std::make_shared<InputReferenceExpr>(BIGINT(), "a")}},
      }),
      "Property format = a is not constant");
}

} // namespace
} // namespace facebook::axiom::logical_plan

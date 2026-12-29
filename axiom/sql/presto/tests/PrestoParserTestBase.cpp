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

#include "axiom/sql/presto/tests/PrestoParserTestBase.h"
#include <folly/container/F14Map.h>
#include <gmock/gmock.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/ExprPrinter.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

void PrestoParserTestBase::SetUpTestCase() {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});

  facebook::axiom::functions::prestosql::PrestoFunctions::
      registerVeloxFunctions();
}

void PrestoParserTestBase::SetUp() {
  connector_ =
      std::make_shared<facebook::axiom::connector::TestConnector>(kConnectorId);
  facebook::velox::connector::registerConnector(connector_);
  facebook::axiom::connector::ConnectorMetadataRegistry::global().insert(
      kConnectorId, connector_->metadata());
  connector_->addTpchTables();
}

void PrestoParserTestBase::TearDown() {
  facebook::axiom::connector::ConnectorMetadataRegistry::global().erase(
      kConnectorId);
  facebook::velox::connector::unregisterConnector(kConnectorId);
  connector_.reset();
}

SqlStatementPtr PrestoParserTestBase::parseSql(std::string_view sql) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  return parser.parse(sql, true);
}

SqlStatementPtr PrestoParserTestBase::parseStrictSql(std::string_view sql) {
  SCOPED_TRACE(sql);
  return makeStrictParser().parse(sql, true);
}

lp::LogicalPlanNodePtr PrestoParserTestBase::parseSelect(std::string_view sql) {
  auto statement = parseSql(sql);
  VELOX_CHECK(statement->isSelect(), "Expected SELECT statement");
  return statement->as<SelectStatement>()->plan();
}

void PrestoParserTestBase::testExplain(
    std::string_view sql,
    lp::test::LogicalPlanMatcherBuilder& matcher) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isExplain());

  auto* explainStatement = statement->as<ExplainStatement>();
  ASSERT_FALSE(explainStatement->isAnalyze());
  ASSERT_TRUE(explainStatement->type() == ExplainStatement::Type::kExecutable);

  if (explainStatement->statement()->isSelect()) {
    auto* selectStatement =
        explainStatement->statement()->as<SelectStatement>();

    auto logicalPlan = selectStatement->plan();
    AXIOM_ASSERT_LOGICAL_PLAN(logicalPlan, matcher.build());
  } else if (explainStatement->statement()->isInsert()) {
    auto* insertStatement =
        explainStatement->statement()->as<InsertStatement>();

    auto logicalPlan = insertStatement->plan();
    AXIOM_ASSERT_LOGICAL_PLAN(logicalPlan, matcher.build());
  } else {
    FAIL() << "Unexpected statement: "
           << explainStatement->statement()->kindName();
  }
}

void PrestoParserTestBase::testExplainDdl(
    std::string_view sql,
    SqlStatementKind expectedKind) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isExplain());

  auto* explainStatement = statement->as<ExplainStatement>();
  ASSERT_EQ(explainStatement->statement()->kind(), expectedKind);
}

void PrestoParserTestBase::testSelect(
    std::string_view sql,
    lp::test::LogicalPlanMatcherBuilder& matcher,
    const std::unordered_set<std::string>& views) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql, true);
  ASSERT_TRUE(statement->isSelect());

  auto* selectStatement = statement->as<SelectStatement>();

  auto logicalPlan = selectStatement->plan();
  AXIOM_ASSERT_LOGICAL_PLAN(logicalPlan, matcher.build());

  ASSERT_EQ(views.size(), selectStatement->views().size());

  for (const auto& view : views) {
    ASSERT_TRUE(selectStatement->views().contains(
        {kConnectorId, facebook::axiom::SchemaTableName{"default", view}}))
        << "Missing view: " << view;
  }
}

void PrestoParserTestBase::testInsert(
    std::string_view sql,
    lp::test::LogicalPlanMatcherBuilder& matcher) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isInsert());

  auto insertStatement = statement->as<InsertStatement>();

  auto logicalPlan = insertStatement->plan();
  AXIOM_ASSERT_LOGICAL_PLAN(logicalPlan, matcher.build());
}

void PrestoParserTestBase::testDelete(
    std::string_view sql,
    lp::test::LogicalPlanMatcherBuilder& matcher) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isDelete());

  auto deleteStatement = statement->as<DeleteStatement>();

  auto logicalPlan = deleteStatement->plan();
  AXIOM_ASSERT_LOGICAL_PLAN(logicalPlan, matcher.build());

  const auto* write = logicalPlan->as<lp::TableWriteNode>();
  EXPECT_EQ(lp::WriteKind::kDelete, write->writeKind());
  EXPECT_THAT(write->columnNames(), testing::IsEmpty());
  EXPECT_THAT(write->columnExpressions(), testing::IsEmpty());
}

void PrestoParserTestBase::testCtas(
    std::string_view sql,
    const std::string& tableName,
    const RowTypePtr& tableSchema,
    lp::test::LogicalPlanMatcherBuilder& matcher,
    const std::unordered_map<std::string, std::string>& properties) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isCreateTableAsSelect());

  const auto& ctas = *statement->as<DdlSqlStatement>()
                          ->statement()
                          ->as<lp::CreateTableAsStatement>();

  ASSERT_EQ(ctas.tableName().table, tableName);
  ASSERT_TRUE(*ctas.rowType() == *tableSchema);

  AXIOM_ASSERT_LOGICAL_PLAN(ctas.plan(), matcher.build());

  assertProperties(ctas.properties(), properties);
}

void PrestoParserTestBase::testCreateTable(
    std::string_view sql,
    const std::string& tableName,
    const RowTypePtr& tableSchema,
    const std::unordered_map<std::string, std::string>& properties) {
  SCOPED_TRACE(sql);
  auto parser = makeParser();

  auto statement = parser.parse(sql);
  ASSERT_TRUE(statement->isCreateTable());

  const auto& createTable = *statement->as<DdlSqlStatement>()
                                 ->statement()
                                 ->as<lp::CreateTableStatement>();

  ASSERT_EQ(createTable.tableName().table, tableName);
  ASSERT_TRUE(*createTable.declaration().rowType() == *tableSchema);

  assertProperties(createTable.declaration().properties, properties);
}

// static
void PrestoParserTestBase::assertProperties(
    const folly::F14FastMap<std::string, lp::ExprPtr>& actual,
    const std::unordered_map<std::string, std::string>& expected) {
  ASSERT_EQ(expected.size(), actual.size());
  for (const auto& [key, value] : expected) {
    ASSERT_TRUE(actual.contains(key)) << key;
    ASSERT_EQ(value, lp::ExprPrinter::toText(*actual.at(key))) << key;
  }
}

} // namespace axiom::sql::presto::test

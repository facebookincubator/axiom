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
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/logical_plan/tests/TestTableFunctions.h"
#include "axiom/sql/presto/PrestoParser.h"
#include "axiom/sql/presto/PrestoSqlError.h"
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "axiom/sql/presto/tests/LogicalPlanMatcher.h"
#include "velox/core/QueryCtx.h"

namespace axiom::sql::presto::test {

/// Shared test fixture for PrestoParser tests. Registers scalar and
/// aggregate functions once per test suite and creates a TestConnector
/// with TPC-H table schemas for each test.
class PrestoParserTestBase : public testing::Test {
 public:
  static constexpr const char* kConnectorId = "test";
  static constexpr auto kDefaultSchema =
      facebook::axiom::connector::TestConnector::kDefaultSchema;

  /// Registers Presto scalar and aggregate functions. Called once per suite.
  static void SetUpTestCase();

  /// Creates and registers a TestConnector with TPC-H table schemas.
  void SetUp() override;

  /// Unregisters the connector.
  void TearDown() override;

  /// Parses a SQL statement with expression optimization enabled.
  SqlStatementPtr parseSql(std::string_view sql);

  /// Parses a DDL statement and returns its logical form, which must be a 'T'.
  template <typename T>
  std::shared_ptr<const T> parseDdl(std::string_view sql) {
    const auto statement = parseSql(sql);
    const auto* ddl = statement->as<DdlSqlStatement>();
    VELOX_CHECK_NOT_NULL(ddl, "Expected a DDL statement: {}", sql);
    auto typed = std::dynamic_pointer_cast<const T>(ddl->statement());
    VELOX_CHECK_NOT_NULL(typed, "Unexpected DDL statement: {}", sql);
    return typed;
  }

  /// Parses a SQL statement like parseSql, with Friendly SQL disabled.
  SqlStatementPtr parseStrictSql(std::string_view sql);

  /// Parses a SELECT statement and returns the logical plan.
  facebook::axiom::logical_plan::LogicalPlanNodePtr parseSelect(
      std::string_view sql);

  /// Parses an EXPLAIN statement and verifies the underlying plan matches.
  void testExplain(
      std::string_view sql,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder& matcher);

  /// Verifies that EXPLAIN can parse DDL statements (CREATE TABLE, DROP TABLE).
  /// DDL statements do not have logical plans, so we only verify parsing.
  void testExplainDdl(std::string_view sql, SqlStatementKind expectedKind);

  /// Parses a SELECT statement and verifies the logical plan matches.
  /// Optionally checks that the expected set of views were accessed.
  void testSelect(
      std::string_view sql,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder& matcher,
      const std::unordered_set<std::string>& views = {});

  /// @overload Accepts an rvalue matcher for inline construction.
  void testSelect(
      std::string_view sql,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder&& matcher,
      const std::unordered_set<std::string>& views = {}) {
    testSelect(sql, matcher, views);
  }

  /// Parses an INSERT statement and verifies the logical plan matches.
  void testInsert(
      std::string_view sql,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder& matcher);

  /// Parses a DELETE statement and verifies the logical plan matches, and
  /// that its root is a kDelete write carrying no columns.
  void testDelete(
      std::string_view sql,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder& matcher);

  /// Parses a CREATE TABLE AS SELECT statement and verifies the table name,
  /// schema, logical plan, and optional table properties.
  void testCtas(
      std::string_view sql,
      const std::string& tableName,
      const facebook::velox::RowTypePtr& tableSchema,
      facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder& matcher,
      const std::unordered_map<std::string, std::string>& properties = {});

  /// Parses a CREATE TABLE statement and verifies the table name, schema,
  /// and optional properties.
  void testCreateTable(
      std::string_view sql,
      const std::string& tableName,
      const facebook::velox::RowTypePtr& tableSchema,
      const std::unordered_map<std::string, std::string>& properties = {});

 protected:
  // Checks that 'actual' has exactly the properties in 'expected', each
  // printed as its expression text.
  static void assertProperties(
      const folly::F14FastMap<
          std::string,
          facebook::axiom::logical_plan::ExprPtr>& actual,
      const std::unordered_map<std::string, std::string>& expected);

  /// Returns a matcher builder starting with a table scan node.
  static facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder
  matchScan() {
    return facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder()
        .tableScan();
  }

  /// Returns a matcher builder starting with a table scan node for the given
  /// table.
  static facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder
  matchScan(const std::string& tableName) {
    return facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder()
        .tableScan(tableName);
  }

  /// Returns a matcher builder starting with a graph match node with the
  /// specified outputs. See LogicalPlanMatcherBuilder::graphMatch.
  static facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder
  matchGraph(const std::vector<std::string>& outputs) {
    return facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder()
        .graphMatch(outputs);
  }

  /// Returns a matcher builder starting with a values node.
  static facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder
  matchValues() {
    return facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder()
        .values();
  }

  /// Returns a matcher builder starting with a values node of the given
  /// output type.
  static facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder
  matchValues(const facebook::velox::RowTypePtr& outputType) {
    return facebook::axiom::logical_plan::test::LogicalPlanMatcherBuilder()
        .values(outputType);
  }

  // Returns a QueryCtx with a session time zone, as a Presto session has, so
  // CURRENT_TIMESTAMP and the like fold.
  static std::shared_ptr<facebook::velox::core::QueryCtx> makeQueryCtx() {
    using facebook::velox::core::QueryConfig;
    return facebook::velox::core::QueryCtx::create(
        /*executor=*/nullptr,
        QueryConfig{{
            {QueryConfig::kSessionTimezone, "America/Los_Angeles"},
            {QueryConfig::kAdjustTimestampToTimezone, "true"},
        }});
  }

  ParserSessionPtr makeParserSession(ParserOptions options = {}) {
    return std::make_shared<ParserSession>(
        facebook::axiom::connector::makeTestContext(/*queryId=*/"test"),
        facebook::axiom::connector::makeTestStatWriter(),
        facebook::axiom::connector::Properties{},
        std::move(options),
        vectorIndexCodecTrainer_,
        tableFunctions_,
        constantEvaluator_);
  }

  /// Creates a PrestoParser configured with the test connector and
  /// 'parserOptions_'.
  PrestoParser makeParser() {
    return PrestoParser(
        kConnectorId, "default", makeParserSession(parserOptions_));
  }

  /// Creates a PrestoParser with Friendly SQL disabled.
  PrestoParser makeStrictParser() {
    ParserOptions options;
    options.friendlySql = false;
    return PrestoParser(
        kConnectorId, "default", makeParserSession(std::move(options)));
  }

  /// Test connector with TPC-H table schemas. Supports addTable, createView,
  /// and dropView for test-specific customization.
  std::shared_ptr<facebook::axiom::connector::TestConnector> connector_;

  /// Options of the parsers makeParser() creates.
  ParserOptions parserOptions_;

  /// The codec trainer of the parser sessions makeParserSession() creates, or
  /// null.
  std::shared_ptr<const VectorIndexCodecTrainer> vectorIndexCodecTrainer_;

  /// The table functions of the parser sessions makeParserSession() creates:
  /// TestTableFunctions.
  std::shared_ptr<const facebook::axiom::logical_plan::TableFunctionRegistry>
      tableFunctions_{facebook::axiom::logical_plan::test::TestTableFunctions::
                          makePrestoRegistry()};

  /// Folds constant expressions in the parser sessions makeParserSession()
  /// creates, as the Axiom CLI and Axel do. A subclass may replace it; null
  /// leaves constant expressions unfolded.
  facebook::axiom::logical_plan::ExprResolver::ConstantEvaluator
      constantEvaluator_{
          facebook::axiom::logical_plan::ExprResolver::makeConstantEvaluator(
              makeQueryCtx())};
};

} // namespace axiom::sql::presto::test

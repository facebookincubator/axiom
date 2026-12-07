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

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "axiom/common/Enums.h"

namespace facebook::axiom::optimizer::test {

/// Selects the connector a .sql test file's setup DDL and queries run against.
enum class TestConnectorKind {
  /// In-memory TestConnector (default).
  kTest,
  /// LocalHive connector: setup DDL runs as real CREATE TABLE / INSERT / CTAS,
  /// so on-disk data, partition metadata, and write-time stats are available
  /// (e.g. for metadata-count folds).
  kLocalHive,
};

/// Represents a single SQL query parsed from a test file, along with its
/// assertion type and any annotation parameters.
struct QueryEntry {
  enum class Type { kResults, kOrdered, kCount };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Type)

  std::string sql;
  Type type{Type::kResults};
  std::optional<std::string> duckDbSql;
  uint64_t expectedCount{0};
  /// Set by `-- error: msg`: the query is expected to fail with an error
  /// containing this message. Empty when the query is expected to succeed.
  std::string expectedError;
  bool checkColumnNames{false};
  /// Session properties the query runs with, set by `-- session: <name> =
  /// <value>` lines and keyed by the qualified property name.
  std::map<std::string, std::string> sessionProperties;
  int32_t lineNumber{0};
};

/// Represents the contents of a parsed .sql test file: setup statements
/// to install reference tables, plus the query entries that test against
/// them.
struct SqlFile {
  /// Parse-time options.
  struct Options {
    /// Names of file-level directives to capture. A top-of-file
    /// `-- <name>: <value>` line whose name is listed here is stored in
    /// `directives`; names not listed are treated as plain comments. Lets a
    /// consumer define directives the shared parser need not know about.
    std::vector<std::string> customSetupDirectives;
  };

  /// DDL statements (CREATE TABLE / INSERT INTO …) collected from the
  /// file's setup directives in source order. Run before any query in the
  /// file executes.
  std::vector<std::string> setupStatements;

  /// Query entries parsed from the body of the file.
  std::vector<QueryEntry> entries;

  /// Values of the custom directives requested via
  /// Options::customSetupDirectives and present in the file, keyed by directive
  /// name.
  std::map<std::string, std::string> directives;

  /// Connector the file's setup DDL and queries run against, from a top-of-file
  /// '-- connector: <test|hive>' directive. Defaults to kTest.
  TestConnectorKind connector{TestConnectorKind::kTest};

  /// Parses 'content' into setup statements and queries.
  ///
  /// Setup directives recognized at the top of 'content' (before the first
  /// query):
  ///   -- connector: <test|hive>
  ///       Selects the connector for the whole file. Defaults to 'test'.
  ///   -- setup_file: relative/path.sql
  ///       Splices in the contents of another .sql file, parsed as a
  ///       sequence of setup statements separated by '----'. Path is
  ///       resolved relative to 'baseDir'.
  ///   -- setup
  ///       Begins an inline setup block. Statements within the block are
  ///       separated by '----'.
  ///   -- end_setup
  ///       Ends an inline setup block.
  ///   -- define <name>
  ///       Begins the body of macro 'name', which ends at '-- end_define'.
  ///       Each '${name}' in a setup statement, a query or its '-- duckdb:'
  ///       SQL is replaced
  ///       with the body verbatim, including inside string literals. A
  ///       '${name}' inside a macro body is not expanded. A reference to an
  ///       undefined macro, or a name defined twice, fails the parse.
  /// Setup directive forms may appear any number of times in any order.
  /// Statements are collected in source order. The first non-directive
  /// line outside a setup or define block (including a plain '-- ' comment)
  /// switches the parser to query mode; everything from that line on is
  /// passed to the query parser.
  ///
  /// Queries are separated by '----'. Comment lines starting with '-- '
  /// before each query may carry annotations:
  ///   -- ordered         -> assertOrderedResults
  ///   -- count N         -> assertResultCount(sql, N)
  ///   -- error: message  -> expect the query to fail with this error
  ///   -- duckdb: sql     -> use alternate SQL for DuckDB comparison. Comment
  ///                         lines that follow, indented by at least one
  ///                         space after '-- ', continue the SQL.
  ///   -- columns         -> verify column names match DuckDB
  ///   -- disabled        -> skip this query
  ///   -- session: name = value -> run the query with session property
  ///                               'name' set to 'value', as SET SESSION
  ///                               does; may appear once per property
  /// Every directive that takes a value requires one, and accepts it with or
  /// without a space after the separator: `-- error:boom` and `-- error: boom`
  /// are the same directive.
  /// Unrecognized '-- ' lines before SQL starts are treated as plain
  /// comments and ignored. '-- ' lines after SQL starts are part of the
  /// SQL body.
  ///
  /// @param baseDir Directory used to resolve setup_file paths. Pass an
  /// empty string when no setup_file directives are expected (e.g. unit
  /// tests of the parser).
  /// @param options Parse-time options; see Options.
  static SqlFile parse(
      std::string_view content,
      std::string_view baseDir,
      const Options& options = {});
};

} // namespace facebook::axiom::optimizer::test

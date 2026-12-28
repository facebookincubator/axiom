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

#include <folly/coro/Task.h>

#include "axiom/connectors/ConnectorContext.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/logical_plan/DdlStatement.h"
#include "velox/core/QueryCtx.h"

namespace facebook::axiom::application {

/// Runs logical DDL statements against connectors: evaluates each statement's
/// properties, builds the connector's definitions from its declarations, and
/// calls the connector. Every engine runs DDL through it, whatever dialect the
/// statement came from.
///
///   auto result = co_await DdlExecutor::co_execute(
///       *statement, *connectorContext, queryCtx);
///
/// Properties are evaluated in 'queryCtx', whose config holds the session's
/// settings, such as the time zone. 'queryCtx' must not be null.
///
/// A CreateTableAsStatement runs in two parts. co_createTable stages its
/// table; the engine then plans and runs statement.plan() against that table,
/// and the table becomes visible when the write commits.
class DdlExecutor {
 public:
  /// What running a statement did.
  struct Result {
    /// For a CreateTableStatement, the table, created empty and committed, or
    /// nullptr when it existed and the statement says IF NOT EXISTS. Nullptr
    /// for any other statement.
    connector::TablePtr table;

    /// Whether the statement changed the catalog: false when IF EXISTS or IF
    /// NOT EXISTS made it a no-op. Nullopt when the table an ALTER TABLE names
    /// does not exist and the statement says IF EXISTS. Always true for a
    /// schema statement: the connector does not report a no-op.
    std::optional<bool> applied;
  };

  /// Runs 'statement' against its connector in 'context'. 'statement' must
  /// not be a CreateTableAsStatement: use co_createTable.
  static folly::coro::Task<Result> co_execute(
      const logical_plan::DdlStatement& statement,
      connector::ConnectorContext& context,
      const std::shared_ptr<velox::core::QueryCtx>& queryCtx);

  /// Returns what EXPLAIN prints for 'statement': its toString(), after
  /// resolving and checking what it names without changing anything: a table
  /// statement's table, or whether a schema statement's schema exists. This
  /// gives every engine the same
  /// EXPLAIN output for DDL that runs no query.
  ///
  /// 'statement' must not be a CreateTableAsStatement. Explaining one means
  /// planning its query, and each engine does that with its own optimizer
  /// setup: call co_createTable with 'explain' set and plan the query
  /// against the table it returns.
  static folly::coro::Task<std::string> co_explain(
      const logical_plan::DdlStatement& statement,
      connector::ConnectorContext& context,
      const std::shared_ptr<velox::core::QueryCtx>& queryCtx);

  /// Stages the table of 'statement' for its write and returns it: the write's
  /// columns, nullable, with the statement's comment and properties. With
  /// 'explain', returns the table without creating it.
  static folly::coro::Task<connector::TablePtr> co_createTable(
      const logical_plan::CreateTableAsStatement& statement,
      connector::ConnectorContext& context,
      const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
      bool explain);
};

} // namespace facebook::axiom::application

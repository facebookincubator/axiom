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
#include "axiom/application/DdlExecutor.h"

#include "axiom/optimizer/ConstantExprEvaluator.h"

namespace facebook::axiom::application {

namespace {

namespace lp = logical_plan;

folly::F14FastMap<std::string, velox::Variant> evaluate(
    const lp::DdlProperties& properties,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  return optimizer::ConstantExprEvaluator::evaluateProperties(
      properties, queryCtx);
}

connector::ColumnDefinition toDefinition(
    const lp::ColumnDeclaration& column,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  return {
      .name = column.name,
      .type = column.type,
      .nullable = column.nullable,
      .comment = column.comment,
      .properties = evaluate(column.properties, queryCtx),
  };
}

connector::VectorIndexDefinition toDefinition(
    const lp::VectorIndexDeclaration& index,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  return {
      .name = index.name,
      .column = index.column,
      .key = index.key,
      .properties = evaluate(index.properties, queryCtx),
  };
}

connector::TableDefinition toDefinition(
    const lp::TableDeclaration& declaration,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  connector::TableDefinition definition{
      .comment = declaration.comment,
      .properties = evaluate(declaration.properties, queryCtx),
      .primaryKey = declaration.primaryKey,
  };
  definition.columns.reserve(declaration.columns.size());
  for (const auto& column : declaration.columns) {
    definition.columns.push_back(toDefinition(column, queryCtx));
  }
  definition.vectorIndexes.reserve(declaration.vectorIndexes.size());
  for (const auto& index : declaration.vectorIndexes) {
    definition.vectorIndexes.push_back(toDefinition(index, queryCtx));
  }
  return definition;
}

folly::coro::Task<connector::TablePtr> co_createEmptyTable(
    const lp::CreateTableStatement& statement,
    connector::ConnectorMetadata& metadata,
    connector::ConnectorSessionPtr session,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    bool explain) {
  auto definition = toDefinition(statement.declaration(), queryCtx);
  if (explain) {
    co_return co_await metadata.co_createTable(
        std::move(session),
        statement.tableName(),
        std::move(definition),
        statement.ifNotExists(),
        /*explain=*/true);
  }
  auto table = co_await metadata.co_createEmptyTable(
      std::move(session),
      statement.tableName(),
      std::move(definition),
      statement.ifNotExists());
  VELOX_CHECK(table != nullptr || statement.ifNotExists());
  co_return table;
}

folly::coro::Task<DdlExecutor::Result> co_run(
    const lp::DdlStatement& statement,
    connector::ConnectorContext& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    bool explain) {
  VELOX_CHECK_NOT_NULL(queryCtx);
  const auto connectorId = statement.connectorId();
  const auto metadataPtr =
      context.metadataRegistry().get(std::string(connectorId));
  auto& metadata = *metadataPtr;
  auto session = context.sessionFor(connectorId);

  switch (statement.kind()) {
    case lp::DdlKind::kCreateTable: {
      auto table = co_await co_createEmptyTable(
          *statement.as<lp::CreateTableStatement>(),
          metadata,
          std::move(session),
          queryCtx,
          explain);
      const bool applied = table != nullptr;
      co_return DdlExecutor::Result{
          .table = std::move(table), .applied = applied};
    }
    case lp::DdlKind::kCreateTableAs:
      VELOX_FAIL("CREATE TABLE AS must run through co_createTable");
    case lp::DdlKind::kDropTable: {
      const auto& drop = *statement.as<lp::DropTableStatement>();
      co_return DdlExecutor::Result{
          .applied = metadata.dropTable(
              session, drop.tableName(), drop.ifExists(), explain)};
    }
    case lp::DdlKind::kAddColumn: {
      const auto& add = *statement.as<lp::AddColumnStatement>();
      co_return DdlExecutor::Result{
          .applied = co_await metadata.co_addColumn(
              std::move(session),
              add.tableName(),
              toDefinition(add.column(), queryCtx),
              add.ifTableExists(),
              add.ifNotExists(),
              explain)};
    }
    case lp::DdlKind::kAddVectorIndex: {
      const auto& add = *statement.as<lp::AddVectorIndexStatement>();
      co_return DdlExecutor::Result{
          .applied = co_await metadata.co_addVectorIndex(
              std::move(session),
              add.tableName(),
              toDefinition(add.index(), queryCtx),
              add.ifTableExists(),
              add.ifNotExists(),
              explain)};
    }
    case lp::DdlKind::kDropVectorIndex: {
      const auto& drop = *statement.as<lp::DropVectorIndexStatement>();
      co_return DdlExecutor::Result{
          .applied = metadata.dropVectorIndex(
              session,
              drop.tableName(),
              drop.indexName(),
              drop.ifTableExists(),
              drop.ifExists(),
              explain)};
    }
    case lp::DdlKind::kCreateSchema: {
      const auto& create = *statement.as<lp::CreateSchemaStatement>();
      const std::string schemaName{create.schemaName()};
      if (explain) {
        VELOX_USER_CHECK(
            create.ifNotExists() || !metadata.schemaExists(session, schemaName),
            "Schema already exists: {}",
            schemaName);
        co_return DdlExecutor::Result{.applied = false};
      }
      metadata.createSchema(
          session,
          schemaName,
          create.ifNotExists(),
          evaluate(create.properties(), queryCtx));
      co_return DdlExecutor::Result{.applied = true};
    }
    case lp::DdlKind::kDropSchema: {
      const auto& drop = *statement.as<lp::DropSchemaStatement>();
      const std::string schemaName{drop.schemaName()};
      if (explain) {
        VELOX_USER_CHECK(
            drop.ifExists() || metadata.schemaExists(session, schemaName),
            "Schema does not exist: {}",
            schemaName);
        co_return DdlExecutor::Result{.applied = false};
      }
      metadata.dropSchema(session, schemaName, drop.ifExists());
      co_return DdlExecutor::Result{.applied = true};
    }
  }
  VELOX_UNREACHABLE();
}

} // namespace

// static
folly::coro::Task<DdlExecutor::Result> DdlExecutor::co_execute(
    const lp::DdlStatement& statement,
    connector::ConnectorContext& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  co_return co_await co_run(statement, context, queryCtx, /*explain=*/false);
}

// static
folly::coro::Task<std::string> DdlExecutor::co_explain(
    const lp::DdlStatement& statement,
    connector::ConnectorContext& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  co_await co_run(statement, context, queryCtx, /*explain=*/true);
  co_return statement.toString();
}

// static
folly::coro::Task<connector::TablePtr> DdlExecutor::co_createTable(
    const lp::CreateTableAsStatement& statement,
    connector::ConnectorContext& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    bool explain) {
  VELOX_CHECK_NOT_NULL(queryCtx);
  const auto connectorId = statement.connectorId();
  auto definition = connector::TableDefinition::create(
      statement.rowType(), evaluate(statement.properties(), queryCtx));
  definition.comment = statement.comment();
  auto table = co_await context.metadataRegistry()
                   .get(std::string(connectorId))
                   ->co_createTable(
                       context.sessionFor(connectorId),
                       statement.tableName(),
                       std::move(definition),
                       /*ifNotExists=*/false,
                       explain);
  VELOX_CHECK_NOT_NULL(table);
  co_return table;
}

} // namespace facebook::axiom::application

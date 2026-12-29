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

#include "axiom/sql/presto/SqlStatement.h"

#include <folly/container/F14Map.h>

namespace axiom::sql::presto {

namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

const auto& statementKindNames() {
  static const folly::F14FastMap<SqlStatementKind, std::string_view> kNames = {
      {SqlStatementKind::kSelect, "SELECT"},
      {SqlStatementKind::kCreateTable, "CREATE TABLE"},
      {SqlStatementKind::kCreateTableAsSelect, "CREATE TABLE AS SELECT"},
      {SqlStatementKind::kInsert, "INSERT"},
      {SqlStatementKind::kRefreshVectorIndex, "REFRESH VECTOR INDEX"},
      {SqlStatementKind::kDelete, "DELETE"},
      {SqlStatementKind::kDropTable, "DROP TABLE"},
      {SqlStatementKind::kAddVectorIndex, "ADD VECTOR INDEX"},
      {SqlStatementKind::kDropVectorIndex, "DROP VECTOR INDEX"},
      {SqlStatementKind::kCreateSchema, "CREATE SCHEMA"},
      {SqlStatementKind::kDropSchema, "DROP SCHEMA"},
      {SqlStatementKind::kExplain, "EXPLAIN"},
      {SqlStatementKind::kShowStatsForQuery, "SHOW STATS FOR"},
      {SqlStatementKind::kShowSession, "SHOW SESSION"},
      {SqlStatementKind::kSetSession, "SET SESSION"},
      {SqlStatementKind::kResetSession, "RESET SESSION"},
      {SqlStatementKind::kUse, "USE"},
      {SqlStatementKind::kAddColumn, "ALTER TABLE ADD COLUMN"},
      {SqlStatementKind::kCall, "CALL"},
  };

  return kNames;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(SqlStatementKind, statementKindNames);

std::string_view SqlStatement::kindName() const {
  return SqlStatementKindName::toName(kind_);
}

facebook::axiom::connector::QueryKind SqlStatement::queryKind() const {
  using facebook::axiom::connector::QueryKind;
  switch (kind_) {
    case SqlStatementKind::kSelect:
    case SqlStatementKind::kShowStatsForQuery:
    case SqlStatementKind::kShowSession:
    case SqlStatementKind::kSetSession:
    case SqlStatementKind::kResetSession:
    case SqlStatementKind::kUse:
      return QueryKind::kRead;
    case SqlStatementKind::kExplain: {
      // EXPLAIN ANALYZE runs the statement; the others only plan it.
      const auto* explain = as<ExplainStatement>();
      return explain->isAnalyze() ? explain->statement()->queryKind()
                                  : QueryKind::kRead;
    }
    case SqlStatementKind::kCreateTable:
    case SqlStatementKind::kCreateTableAsSelect:
    case SqlStatementKind::kInsert:
    case SqlStatementKind::kRefreshVectorIndex:
    case SqlStatementKind::kDelete:
    case SqlStatementKind::kDropTable:
    case SqlStatementKind::kAddVectorIndex:
    case SqlStatementKind::kDropVectorIndex:
    case SqlStatementKind::kCreateSchema:
    case SqlStatementKind::kDropSchema:
    case SqlStatementKind::kAddColumn:
    case SqlStatementKind::kCall:
      return QueryKind::kWrite;
  }
  VELOX_UNREACHABLE();
}

namespace {

SqlStatementKind toStatementKind(lp::DdlKind kind) {
  switch (kind) {
    case lp::DdlKind::kCreateTable:
      return SqlStatementKind::kCreateTable;
    case lp::DdlKind::kCreateTableAs:
      return SqlStatementKind::kCreateTableAsSelect;
    case lp::DdlKind::kDropTable:
      return SqlStatementKind::kDropTable;
    case lp::DdlKind::kAddColumn:
      return SqlStatementKind::kAddColumn;
    case lp::DdlKind::kAddVectorIndex:
      return SqlStatementKind::kAddVectorIndex;
    case lp::DdlKind::kDropVectorIndex:
      return SqlStatementKind::kDropVectorIndex;
    case lp::DdlKind::kCreateSchema:
      return SqlStatementKind::kCreateSchema;
    case lp::DdlKind::kDropSchema:
      return SqlStatementKind::kDropSchema;
  }
  VELOX_UNREACHABLE();
}

// Returns the table 'statement' creates, drops or alters. Nullopt for a
// schema statement.
std::optional<facebook::axiom::CatalogSchemaTableName> targetTable(
    const lp::DdlStatement& statement) {
  if (const auto* table = statement.as<lp::TableDdlStatement>()) {
    return table->targetTable();
  }
  return std::nullopt;
}

} // namespace

DdlSqlStatement::DdlSqlStatement(
    lp::DdlStatementPtr statement,
    ViewMap views,
    std::unordered_set<facebook::axiom::CatalogSchemaTableName> inputTables)
    : SqlStatement(
          toStatementKind(statement->kind()),
          std::move(views),
          lp::ReferencedTables{
              std::move(inputTables),
              targetTable(*statement)}),
      statement_{std::move(statement)} {}

} // namespace axiom::sql::presto

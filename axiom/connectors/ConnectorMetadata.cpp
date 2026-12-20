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

#include "axiom/connectors/ConnectorMetadata.h"

#include <folly/String.h>
#include <folly/container/F14Set.h>
#include <algorithm>
#include <cctype>
#include <cmath>

#include "axiom/connectors/ConnectorMetadataRegistry.h"

namespace facebook::axiom::connector {

void applyFilterEstimates(
    const folly::F14FastMap<std::string, const velox::common::Filter*>&
        commonFilters,
    const velox::core::TypedExprPtr& remainingFilter,
    const std::vector<const Column*>& columns,
    const FilterSelectivityEstimator& estimator,
    FilteredTableStats& stats) {
  if (stats.columnStats.empty()) {
    return;
  }

  folly::F14FastMap<std::string, const velox::Type*> typeByName;
  typeByName.reserve(columns.size());
  for (const auto* column : columns) {
    typeByName.emplace(column->name(), column->type().get());
  }

  folly::F14FastMap<std::string, TypedColumnStatistics> columnStatsByName;
  folly::F14FastMap<std::string, size_t> indexByName;
  for (size_t i = 0; i < stats.columnStats.size(); ++i) {
    const auto& columnStats = stats.columnStats[i];
    auto typeIt = typeByName.find(columnStats.name);
    VELOX_CHECK(
        typeIt != typeByName.end(),
        "Missing type for statistics column {}",
        columnStats.name);
    columnStatsByName.emplace(
        columnStats.name, TypedColumnStatistics{typeIt->second, columnStats});
    indexByName[columnStats.name] = i;
  }

  double selectivity = 1.0;
  const auto fold = [&](const FilterEstimate& estimate) {
    selectivity *= estimate.selectivity;
    for (const auto& [name, refined] : estimate.columnStats) {
      auto it = indexByName.find(name);
      if (it == indexByName.end()) {
        continue;
      }
      // Overwrite the refined fields, preserving name/numValues/etc.
      auto& existing = stats.columnStats[it->second];
      existing.numDistinct = refined.numDistinct;
      existing.min = refined.min;
      existing.max = refined.max;
      existing.nullPct = refined.nullPct;
      existing.nonNull = refined.nonNull;
    }
  };

  if (!commonFilters.empty()) {
    fold(estimator.estimate(commonFilters, columnStatsByName));
  }
  if (remainingFilter != nullptr) {
    std::vector<velox::core::TypedExprPtr> remaining{remainingFilter};
    fold(estimator.estimate(remaining, columnStatsByName));
  }

  stats.numRows =
      static_cast<uint64_t>(std::llround(stats.numRows * selectivity));
}

namespace {

const auto& writeKindNames() {
  static const folly::F14FastMap<WriteKind, std::string_view> kNames = {
      {WriteKind::kCreate, "CREATE"},
      {WriteKind::kInsert, "INSERT"},
      {WriteKind::kUpdate, "UPDATE"},
      {WriteKind::kDelete, "DELETE"},
      {WriteKind::kVectorIndexRefresh, "VECTOR_INDEX_REFRESH"},
  };
  return kNames;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(WriteKind, writeKindNames);

namespace {

const auto& discreteValueExtremeNames() {
  static const folly::F14FastMap<DiscreteValueExtreme, std::string_view>
      kNames = {
          {DiscreteValueExtreme::kMin, "MIN"},
          {DiscreteValueExtreme::kMax, "MAX"},
      };
  return kNames;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(DiscreteValueExtreme, discreteValueExtremeNames);

// static
DeleteLayout DeleteLayout::metadata() {
  return DeleteLayout(false, {}, {}, nullptr, {}, {});
}

// static
DeleteLayout DeleteLayout::rowLevel(
    std::vector<ComputedColumn> computedColumns,
    std::vector<std::string> shuffleKeys,
    std::shared_ptr<const PartitionType> partitionType,
    std::vector<std::string> sortKeys,
    std::vector<SortOrder> sortOrders) {
  VELOX_CHECK_EQ(
      sortKeys.size(),
      sortOrders.size(),
      "Delete sort keys and sort orders must be one-to-one");
  VELOX_CHECK_EQ(
      shuffleKeys.empty(),
      partitionType == nullptr,
      "Delete shuffle keys and partition type must be specified together");
  if (partitionType != nullptr) {
    VELOX_CHECK_EQ(
        shuffleKeys.size(),
        partitionType->keyTypes().size(),
        "Delete shuffle keys must match the partition type's keys");
  }
  folly::F14FastSet<std::string_view> computedNames;
  for (const auto& column : computedColumns) {
    VELOX_CHECK(!column.name.empty(), "Computed delete column requires a name");
    VELOX_CHECK_NOT_NULL(
        column.expr,
        "Computed delete column requires an expression: {}",
        column.name);
    VELOX_CHECK(
        computedNames.emplace(column.name).second,
        "Computed delete column name is duplicated: {}",
        column.name);
  }
  for (const auto& key : shuffleKeys) {
    VELOX_CHECK(!key.empty(), "Delete shuffle key requires a name");
  }
  for (const auto& key : sortKeys) {
    VELOX_CHECK(!key.empty(), "Delete sort key requires a name");
  }
  return DeleteLayout(
      true,
      std::move(computedColumns),
      std::move(shuffleKeys),
      std::move(partitionType),
      std::move(sortKeys),
      std::move(sortOrders));
}

ConnectorDeleteHandle::ConnectorDeleteHandle(
    velox::connector::ConnectorInsertTableHandlePtr veloxHandle,
    velox::RowTypePtr resultType)
    : veloxHandle_{std::move(veloxHandle)}, resultType_{std::move(resultType)} {
  VELOX_CHECK_NOT_NULL(veloxHandle_, "Delete writer handle must not be null");
  VELOX_CHECK_NOT_NULL(resultType_, "Delete result type must not be null");
}

void MetadataCountGroup::checkConsistency() const {
  VELOX_CHECK_GE(numRows, 0, "Row count must be non-negative");
  for (const auto nulls : numNulls) {
    VELOX_CHECK_GE(nulls, 0, "Null count must be non-negative");
    VELOX_CHECK_LE(nulls, numRows, "Null count must not exceed row count");
  }
}

void Procedure::checkConsistency() const {
  folly::F14FastSet<std::string> names;
  bool seenOptional = false;
  for (const auto& parameter : parameters) {
    VELOX_CHECK(!parameter.name.empty(), "Procedure parameter name is empty");
    VELOX_CHECK(
        names.insert(parameter.name).second,
        "Duplicate procedure parameter name: {}",
        parameter.name);
    if (parameter.defaultValue.has_value()) {
      seenOptional = true;
    } else {
      VELOX_CHECK(
          !seenOptional,
          "Required procedure parameter must not follow an optional one: {}",
          parameter.name);
    }
  }
}

namespace {

// @return RowType that represents a subset of 'columns' which are not hidden.
velox::RowTypePtr toSchema(
    const std::vector<std::unique_ptr<const Column>>& columns) {
  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  names.reserve(columns.size());
  types.reserve(columns.size());
  for (const auto& column : columns) {
    if (column->hidden()) {
      continue;
    }
    names.push_back(column->name());
    types.push_back(column->type());
  }
  return velox::ROW(std::move(names), std::move(types));
}

std::vector<const Column*> toPtrs(
    const std::vector<std::unique_ptr<const Column>>& columns) {
  std::vector<const Column*> ptrs;
  ptrs.reserve(columns.size());
  for (auto& column : columns) {
    ptrs.push_back(column.get());
  }
  return ptrs;
}

folly::F14FastMap<std::string, const Column*> toMap(
    const std::vector<std::unique_ptr<const Column>>& columns) {
  folly::F14FastMap<std::string, const Column*> map;
  for (auto& column : columns) {
    VELOX_CHECK(!column->name().empty(), "Column name cannot be empty");
    auto inserted = map.emplace(column->name(), column.get()).second;
    VELOX_CHECK(inserted, "Duplicate column: {}", column->name());
  }
  return map;
}
} // namespace

Table::Table(
    SchemaTableName name,
    std::vector<std::unique_ptr<const Column>> columns,
    folly::F14FastMap<std::string, velox::Variant> options,
    std::optional<std::string> comment,
    std::vector<std::string> primaryKey)
    : name_(std::move(name)),
      type_(toSchema(columns)),
      columns_(std::move(columns)),
      columnPtrs_(toPtrs(columns_)),
      columnMap_(toMap(columns_)),
      options_(std::move(options)),
      comment_(std::move(comment)),
      primaryKey_(std::move(primaryKey)) {
  VELOX_CHECK(!name_.schema.empty());
  VELOX_CHECK(!name_.table.empty());
  VELOX_CHECK_NOT_NULL(type_);
  for (const auto& column : primaryKey_) {
    VELOX_CHECK_NOT_NULL(
        findColumn(column), "Primary key column not found: {}", column);
  }
}

const TableLayout* Table::primaryLayout() const {
  const auto& allLayouts = layouts();
  VELOX_CHECK_EQ(
      allLayouts.size(),
      1,
      "A table with several layouts must name its primary layout: {}",
      name_.toString());
  return allLayouts.front();
}

const std::string& Table::connectorId() const {
  return primaryLayout()->connectorId();
}

const std::vector<VectorIndexPtr>& Table::vectorIndexes() const {
  static const std::vector<VectorIndexPtr> kNone;
  return kNone;
}

VectorIndexPtr Table::findVectorIndex(std::string_view name) const {
  for (const auto& index : vectorIndexes()) {
    if (index->name == name) {
      return index;
    }
  }
  return nullptr;
}

// static
std::vector<std::unique_ptr<const Column>> Table::makeColumns(
    const velox::RowTypePtr& rowType) {
  std::vector<std::unique_ptr<const Column>> columns;
  columns.reserve(rowType->size());
  for (auto i = 0; i < rowType->size(); ++i) {
    columns.push_back(
        std::make_unique<const Column>(
            rowType->nameOf(i), rowType->childAt(i), /*hidden=*/false));
  }
  return columns;
}

namespace {
velox::RowTypePtr makeRowType(const std::vector<const Column*>& columns) {
  folly::F14FastSet<std::string> uniqueNames;

  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;

  names.reserve(columns.size());
  types.reserve(columns.size());

  for (auto* column : columns) {
    VELOX_CHECK_NOT_NULL(column);
    if (column->hidden()) {
      continue;
    }

    const auto& name = column->name();

    VELOX_CHECK(!name.empty());
    VELOX_CHECK(uniqueNames.insert(name).second);

    names.emplace_back(name);
    types.emplace_back(column->type());
  }

  return ROW(std::move(names), std::move(types));
}
} // namespace

TableLayout::TableLayout(
    std::string label,
    const Table* table,
    velox::connector::Connector* connector,
    std::vector<const Column*> columns,
    std::vector<const Column*> partitionColumns,
    std::vector<const Column*> orderColumns,
    std::vector<SortOrder> sortOrder,
    std::vector<const Column*> lookupKeys,
    bool supportsScan)
    : label_(std::move(label)),
      table_(table),
      connector_(connector),
      columns_(std::move(columns)),
      partitionColumns_(std::move(partitionColumns)),
      orderColumns_(std::move(orderColumns)),
      sortOrder_(std::move(sortOrder)),
      lookupKeys_(std::move(lookupKeys)),
      supportsScan_(supportsScan),
      rowType_{makeRowType(columns_)} {
  VELOX_CHECK_NOT_NULL(table);
  VELOX_CHECK_NOT_NULL(connector);

  for (auto column : partitionColumns_) {
    VELOX_CHECK_NOT_NULL(column);
  }

  for (auto column : orderColumns_) {
    VELOX_CHECK_NOT_NULL(column);
  }

  VELOX_CHECK_EQ(orderColumns_.size(), sortOrder_.size());

  for (auto column : lookupKeys_) {
    VELOX_CHECK_NOT_NULL(column);
  }
}

const Column* FOLLY_NULLABLE
TableLayout::findColumn(std::string_view name) const {
  for (const auto& column : columns_) {
    if (column->name() == name) {
      return column;
    }
  }
  return nullptr;
}

std::vector<std::string> Table::ioColumnPriority() const {
  std::vector<std::string> priority;
  for (const auto* column : allColumns()) {
    if (column->includeInExplainIo()) {
      priority.push_back(column->name());
    }
  }
  return priority;
}

// static
ConnectorMetadata* FOLLY_NULLABLE
ConnectorMetadata::tryMetadata(std::string_view connectorId) {
  auto metadata =
      ConnectorMetadataRegistry::global().find(std::string(connectorId));
  return metadata == nullptr ? nullptr : metadata.get();
}

// static
ConnectorMetadata* ConnectorMetadata::metadata(std::string_view connectorId) {
  auto* result = tryMetadata(connectorId);
  VELOX_CHECK_NOT_NULL(
      result, "Connector metadata is not registered: {}", connectorId);
  return result;
}

// static
void ConnectorMetadata::registerMetadata(
    std::string_view connectorId,
    std::shared_ptr<ConnectorMetadata> metadata) {
  VELOX_CHECK_NOT_NULL(metadata);
  VELOX_CHECK(!connectorId.empty());
  if (!ConnectorMetadataRegistry::global().find(std::string(connectorId))) {
    ConnectorMetadataRegistry::global().insert(
        std::string(connectorId), std::move(metadata));
  }
}

// static
void ConnectorMetadata::unregisterMetadata(std::string_view connectorId) {
  ConnectorMetadataRegistry::global().erase(std::string(connectorId));
}

// static
void ConnectorMetadata::unregisterAllMetadata() {
  ConnectorMetadataRegistry::global().clear();
}

// static
std::vector<std::string> ConnectorMetadata::allMetadataIds() {
  auto entries = ConnectorMetadataRegistry::global().snapshot();
  std::vector<std::string> ids;
  ids.reserve(entries.size());
  for (auto&& [id, _] : entries) {
    ids.emplace_back(id);
  }
  return ids;
}

std::string ConnectorMetadata::normalizeIdentifier(
    std::string_view identifier) const {
  std::string normalized(identifier);
  std::ranges::transform(normalized, normalized.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return normalized;
}

namespace {

// Checks 'definition' against a table of 'columns' with 'primaryKey', as
// ConnectorMetadata::co_addVectorIndex describes, and sets its key.
ResolvedVectorIndex resolveVectorIndex(
    VectorIndexDefinition definition,
    const velox::RowType& columns,
    const std::vector<std::string>& primaryKey) {
  // The name of the index's centroids table ends with '$', the index's name
  // and VectorIndex::kCentroidsSuffix.
  VELOX_USER_CHECK(
      definition.name.find('$') == std::string::npos,
      "Vector index name must not contain '$': {}",
      definition.name);
  VELOX_USER_CHECK(
      columns.containsChild(definition.column),
      "Vector index column not found: {}",
      definition.column);
  const auto& columnType = columns.findChild(definition.column);
  VELOX_USER_CHECK(
      columnType->equivalent(*velox::ARRAY(velox::REAL())),
      "Vector index column must be an ARRAY(REAL): {} {}",
      definition.column,
      columnType->toString());

  for (const auto& key : definition.key) {
    VELOX_USER_CHECK(
        columns.containsChild(key),
        "Vector index KEY column not found: {}",
        key);
  }
  if (definition.key.empty()) {
    VELOX_USER_CHECK(
        !primaryKey.empty(),
        "Vector index KEY is required for a table without a primary key: {}",
        definition.name);
    definition.key = primaryKey;
  } else {
    VELOX_USER_CHECK(
        primaryKey.empty() || definition.key == primaryKey,
        "Vector index KEY must be the table's primary key: ({}) vs ({})",
        folly::join(", ", definition.key),
        folly::join(", ", primaryKey));
  }
  VELOX_NYI_CHECK_EQ(
      definition.key.size(),
      1,
      "A vector index key of more than one column is not supported yet: {}",
      definition.name);
  const auto& key = definition.key.front();
  const auto& keyType = columns.findChild(key);
  VELOX_NYI_CHECK_EQ(
      keyType->kind(),
      velox::TypeKind::BIGINT,
      "A vector index key of another type than BIGINT is not supported yet: {} {}",
      key,
      keyType->toString());

  auto storageProperties = std::move(definition.properties);
  auto properties = VectorIndexProperties::extract(storageProperties);
  return {
      .name = std::move(definition.name),
      .embeddingColumn = std::move(definition.column),
      .keyColumn = std::move(definition.key.front()),
      .properties = std::move(properties),
      .storageProperties = std::move(storageProperties),
  };
}

} // namespace

folly::coro::Task<TablePtr> ConnectorMetadata::co_createTable(
    ConnectorSessionPtr session,
    SchemaTableName tableName,
    TableDefinition definition,
    bool ifNotExists,
    bool explain) {
  const auto support = supportsCreateTable();
  if (!support.has_value()) {
    VELOX_UNSUPPORTED("Connector does not support CREATE TABLE");
  }
  support->check(definition);
  std::vector<ResolvedVectorIndex> vectorIndexes;
  if (!definition.vectorIndexes.empty()) {
    const auto columns = definition.rowType();
    folly::F14FastSet<std::string> names;
    for (auto& index : definition.vectorIndexes) {
      VELOX_USER_CHECK(
          names.insert(index.name).second,
          "Duplicate vector index name: {}",
          index.name);
      vectorIndexes.push_back(resolveVectorIndex(
          std::move(index), *columns, definition.primaryKey));
    }
    definition.vectorIndexes.clear();
  }
  co_return co_await co_doCreateTable(
      std::move(session),
      std::move(tableName),
      std::move(definition),
      std::move(vectorIndexes),
      ifNotExists,
      explain);
}

folly::coro::Task<std::optional<bool>> ConnectorMetadata::co_addColumn(
    ConnectorSessionPtr session,
    SchemaTableName tableName,
    ColumnDefinition column,
    bool ifTableExists,
    bool ifNotExists,
    bool explain) {
  const auto support = supportsCreateTable();
  if (!support.has_value()) {
    VELOX_UNSUPPORTED("Connector does not support ADD COLUMN");
  }
  support->check(column);
  co_return co_await co_doAddColumn(
      std::move(session),
      std::move(tableName),
      std::move(column),
      ifTableExists,
      ifNotExists,
      explain);
}

folly::coro::Task<std::optional<bool>> ConnectorMetadata::co_addVectorIndex(
    ConnectorSessionPtr session,
    SchemaTableName tableName,
    VectorIndexDefinition definition,
    bool ifTableExists,
    bool ifNotExists,
    bool explain) {
  supportsCreateTable().value_or(TableDefinitionSupport{}).check(definition);
  auto table = findTableForWrite(session, tableName);
  if (table == nullptr) {
    if (ifTableExists) {
      co_return std::nullopt;
    }
    VELOX_USER_FAIL("Table does not exist: {}", tableName.toString());
  }
  auto index = resolveVectorIndex(
      std::move(definition), *table->type(), table->primaryKey());
  co_return co_await co_doAddVectorIndex(
      std::move(session),
      std::move(table),
      std::move(index),
      ifNotExists,
      explain);
}

std::optional<bool> ConnectorMetadata::dropVectorIndex(
    const ConnectorSessionPtr& session,
    const SchemaTableName& tableName,
    std::string_view name,
    bool ifTableExists,
    bool ifExists,
    bool explain) {
  VELOX_USER_CHECK(
      supportsCreateTable().value_or(TableDefinitionSupport{}).vectorIndexes,
      "Vector indexes are not supported by this connector: {}",
      name);
  const auto table = findTableForWrite(session, tableName);
  if (table == nullptr) {
    VELOX_USER_CHECK(
        ifTableExists, "Table does not exist: {}", tableName.toString());
    return std::nullopt;
  }
  return doDropVectorIndex(session, table, name, ifExists, explain);
}

folly::coro::Task<TablePtr> ConnectorMetadata::co_createEmptyTable(
    ConnectorSessionPtr session,
    SchemaTableName tableName,
    TableDefinition definition,
    bool ifNotExists) {
  auto table = co_await co_createTable(
      session,
      std::move(tableName),
      std::move(definition),
      ifNotExists,
      /*explain=*/false);
  if (table == nullptr) {
    co_return nullptr;
  }
  auto handle = beginWrite(
      session,
      table,
      WriteKind::kCreate,
      /*explain=*/false);
  auto committed =
      co_await folly::coro::co_awaitTry(folly::makeSemiFutureWith([&] {
        return finishWrite(
            session,
            handle,
            /*writeResults=*/{},
            /*groupingKeys=*/nullptr,
            /*groupStats=*/{});
      }));
  if (committed.hasException()) {
    // Best-effort abort so a failed commit does not leave connector-side state
    // behind. The commit's error is the one to report.
    co_await folly::coro::co_awaitTry(abortWrite(session, handle));
    co_yield folly::coro::co_error(std::move(committed.exception()));
  }
  co_return table;
}

} // namespace facebook::axiom::connector

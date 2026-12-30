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

#include "axiom/connectors/hive/HiveConnectorMetadata.h"

#include <boost/algorithm/string/predicate.hpp>
#include <fmt/ranges.h>
#include <folly/Conv.h>
#include <folly/Expected.h>
#include <folly/String.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/json/dynamic.h>
#include <folly/json/json.h>
#include <algorithm>
#include <cmath>
#include <type_traits>
#include <utility>
#include "velox/common/Casts.h"
#include "velox/connectors/hive/HiveConfig.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/exec/TableWriter.h"
#include "velox/expression/Expr.h"
#include "velox/expression/ExprConstants.h"
#include "velox/expression/ExprToSubfieldFilter.h"

namespace facebook::axiom::connector::hive {

PartitionValueParsingOptions HiveTableLayout::partitionValueParsingOptions(
    const velox::connector::FileConfig& config,
    const velox::config::ConfigBase* session) {
  return {
      .timestampMode = config.readTimestampPartitionValueAsLocalTime(session)
          ? velox::connector::PartitionValue::TimestampMode::kLocalTime
          : velox::connector::PartitionValue::TimestampMode::kUtc,
      .dateMode = velox::connector::PartitionValue::DateMode::kIsoString,
  };
}

// static
PartitionValueParsingOptions HiveTableLayout::partitionValueParsingOptions(
    const velox::connector::FileConfig& config,
    const ConnectorSession& session) {
  const velox::config::ConfigBase sessionConfig{
      std::unordered_map<std::string, std::string>{
          session.properties().begin(), session.properties().end()}};
  return partitionValueParsingOptions(config, &sessionConfig);
}

namespace {

template <velox::TypeKind kind>
velox::VectorPtr makePartitionVector(
    const velox::TypePtr& type,
    const std::vector<std::optional<std::string_view>>& values,
    velox::connector::PartitionValue::TimestampMode timestampMode,
    velox::connector::PartitionValue::DateMode dateMode,
    velox::memory::MemoryPool* pool) {
  using NativeType = typename velox::TypeTraits<kind>::NativeType;
  auto vector = velox::BaseVector::create<velox::FlatVector<NativeType>>(
      type, values.size(), pool);
  for (velox::vector_size_t i = 0; i < values.size(); ++i) {
    if (!values[i].has_value()) {
      vector->setNull(i, true);
      continue;
    }
    if constexpr (std::is_same_v<NativeType, velox::StringView>) {
      vector->set(i, velox::StringView(*values[i]));
    } else {
      vector->set(
          i,
          velox::connector::PartitionValue::fromString(
              *values[i], *type, timestampMode, dateMode)
              .value<NativeType>());
    }
  }
  return vector;
}

} // namespace

// static
std::vector<ColumnStatistics> HiveTableLayout::partitionColumnStats(
    std::span<const PartitionKeyValues> partitions,
    const velox::RowType& partitionColumns,
    const PartitionValueParsingOptions& parsingOptions) {
  std::vector<ColumnStatistics> result(partitionColumns.size());
  std::vector<folly::F14FastSet<std::string>> distinctValues(
      partitionColumns.size());
  for (const auto& partition : partitions) {
    for (uint32_t column = 0; column < partitionColumns.size(); ++column) {
      const auto& name = partitionColumns.nameOf(column);
      const auto value = partition.find(name);
      VELOX_CHECK(
          value != partition.end(), "Partition does not contain key: {}", name);
      if (!value->second.has_value() ||
          !distinctValues[column].insert(*value->second).second) {
        continue;
      }
      auto variant = velox::connector::PartitionValue::fromString(
          *value->second,
          *partitionColumns.childAt(column),
          parsingOptions.timestampMode,
          parsingOptions.dateMode);
      auto& stats = result[column];
      if (!stats.min.has_value() || variant < *stats.min) {
        stats.min = variant;
      }
      if (!stats.max.has_value() || *stats.max < variant) {
        stats.max = std::move(variant);
      }
    }
  }
  for (uint32_t column = 0; column < partitionColumns.size(); ++column) {
    result[column].name = partitionColumns.nameOf(column);
    result[column].numDistinct =
        static_cast<int64_t>(distinctValues[column].size());
  }
  return result;
}

std::vector<velox::vector_size_t> HiveTableLayout::evaluatePartitionFilter(
    std::span<const PartitionKeyValues> partitions,
    const velox::RowTypePtr& partitionType,
    const PartitionValueParsingOptions& parsingOptions,
    const PartitionFilterEvaluation& filter) {
  std::vector<std::vector<std::optional<std::string_view>>> columns(
      partitionType->size(),
      std::vector<std::optional<std::string_view>>(partitions.size()));
  for (size_t row = 0; row < partitions.size(); ++row) {
    for (uint32_t column = 0; column < partitionType->size(); ++column) {
      const auto& name = partitionType->nameOf(column);
      const auto value = partitions[row].find(name);
      VELOX_CHECK(
          value != partitions[row].end(),
          "Partition does not contain key: {}",
          name);
      columns[column][row] = value->second.has_value()
          ? std::optional<std::string_view>{*value->second}
          : std::nullopt;
    }
  }

  std::vector<velox::VectorPtr> children;
  children.reserve(partitionType->size());
  for (uint32_t i = 0; i < partitionType->size(); ++i) {
    children.push_back(VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(
        makePartitionVector,
        partitionType->childAt(i)->kind(),
        partitionType->childAt(i),
        columns[i],
        parsingOptions.timestampMode,
        parsingOptions.dateMode,
        filter.evaluator.pool()));
  }

  velox::RowVector input(
      filter.evaluator.pool(),
      partitionType,
      nullptr,
      partitions.size(),
      std::move(children));
  velox::VectorPtr result;
  filter.evaluator.evaluate(
      &filter.expression,
      velox::SelectivityVector(partitions.size()),
      input,
      result);

  const auto* values = result->as<velox::SimpleVector<bool>>();
  std::vector<velox::vector_size_t> matches;
  for (velox::vector_size_t i = 0; i < partitions.size(); ++i) {
    if (!result->isNullAt(i) && values->valueAt(i)) {
      matches.push_back(i);
    }
  }
  return matches;
}

HivePartitionType::HivePartitionType(
    int32_t numBuckets,
    int32_t numPartitions,
    std::vector<velox::TypePtr> partitionKeyTypes)
    : numBuckets_(numBuckets),
      numPartitions_(numPartitions),
      partitionKeyTypes_(std::move(partitionKeyTypes)) {
  VELOX_CHECK_GT(numBuckets_, 0);
  VELOX_CHECK_GT(numPartitions_, 0);
  VELOX_CHECK_LE(numPartitions_, numBuckets_);
}

std::shared_ptr<PartitionType> HivePartitionType::copartition(
    const PartitionType& other) const {
  const auto* otherPartitionType = other.as<HivePartitionType>();
  if (otherPartitionType == nullptr) {
    return nullptr;
  }
  const auto& thisTypes = partitionKeyTypes_;
  const auto& otherTypes = otherPartitionType->partitionKeyTypes_;
  if (thisTypes.size() != otherTypes.size()) {
    return nullptr;
  }
  for (size_t i = 0; i < thisTypes.size(); ++i) {
    if (!thisTypes[i]->equivalent(*otherTypes[i])) {
      return nullptr;
    }
  }
  const int32_t otherNumBuckets = otherPartitionType->numBuckets_;
  // Both sides route a bucket to bucket % numPartitions, so the coarser of the
  // two counts is what they agree on; keeping the finer would send a key to
  // different tasks on each side.
  const int32_t numPartitions =
      std::min(numPartitions_, otherPartitionType->numPartitions_);
  if (otherNumBuckets % numBuckets_ == 0) {
    return std::make_shared<HivePartitionType>(
        numBuckets_, numPartitions, thisTypes);
  }
  if (numBuckets_ % otherNumBuckets == 0) {
    return std::make_shared<HivePartitionType>(
        otherNumBuckets, numPartitions, otherTypes);
  }
  return nullptr;
}

std::shared_ptr<PartitionType> HivePartitionType::scaleDown(
    int32_t maxPartitions) const {
  VELOX_CHECK_GT(maxPartitions, 0);
  return std::make_shared<HivePartitionType>(
      numBuckets_, std::min(numBuckets_, maxPartitions), partitionKeyTypes_);
}

velox::core::PartitionFunctionSpecPtr HivePartitionType::makeSpec(
    const std::vector<velox::column_index_t>& channels,
    const std::vector<velox::VectorPtr>& constants,
    bool /*isLocal*/) const {
  std::vector<int> bucketToPartition;
  if (numPartitions_ != numBuckets_) {
    bucketToPartition.reserve(numBuckets_);
    for (int32_t bucket = 0; bucket < numBuckets_; ++bucket) {
      bucketToPartition.push_back(mapBucketToPartition(bucket));
    }
  }
  return std::make_shared<velox::connector::hive::HivePartitionFunctionSpec>(
      numBuckets_, std::move(bucketToPartition), channels, constants);
}

std::string HivePartitionType::toString() const {
  if (numPartitions_ == numBuckets_) {
    return fmt::format("{} Hive buckets", numBuckets_);
  }
  return fmt::format(
      "{} Hive buckets -> {} partitions", numBuckets_, numPartitions_);
}

namespace {

// What a Hive-family connector says about a column the table is partitioned
// by.
constexpr std::string_view kPartitionKey = "partition key";

std::vector<std::unique_ptr<const connector::Column>> makeColumns(
    const velox::RowTypePtr& type,
    bool bucketed,
    bool includeHiddenColumns,
    const std::vector<std::string>& partitionColumnNames = {},
    folly::F14FastMap<std::string, std::string> columnComments = {}) {
  const folly::F14FastSet<std::string> partitionColumns(
      partitionColumnNames.begin(), partitionColumnNames.end());

  std::vector<std::unique_ptr<const connector::Column>> columns;
  columns.reserve(type->size() + 5 + (bucketed ? 1 : 0));

  for (auto i = 0; i < type->size(); i++) {
    const bool isPartitionColumn = partitionColumns.contains(type->nameOf(i));
    auto it = columnComments.find(type->nameOf(i));
    columns.emplace_back(
        std::make_unique<connector::Column>(
            type->nameOf(i),
            type->childAt(i),
            /*hidden=*/false,
            /*includeInExplainIo=*/isPartitionColumn,
            /*extraInfo=*/
            isPartitionColumn ? std::optional<std::string>(kPartitionKey)
                              : std::nullopt,
            /*comment=*/
            it == columnComments.end()
                ? std::nullopt
                : std::optional<std::string>(std::move(it->second))));
  }

  if (includeHiddenColumns) {
    // Add hidden columns.
    columns.emplace_back(
        std::make_unique<connector::Column>(
            HiveTable::kPath, velox::VARCHAR(), /*hidden=*/true));
    columns.emplace_back(
        std::make_unique<connector::Column>(
            HiveTable::kFileSize, velox::BIGINT(), /*hidden=*/true));
    if (bucketed) {
      columns.emplace_back(
          std::make_unique<connector::Column>(
              HiveTable::kBucket, velox::INTEGER(), /*hidden=*/true));
    }
    columns.emplace_back(
        std::make_unique<connector::Column>(
            HiveTable::kRowId, HiveTable::rowIdType(), /*hidden=*/true));
    columns.emplace_back(
        std::make_unique<connector::Column>(
            HiveTable::kRowNumber, velox::BIGINT(), /*hidden=*/true));
    columns.emplace_back(
        std::make_unique<connector::Column>(
            HiveTable::kRowGroupId, velox::VARCHAR(), /*hidden=*/true));
  }

  return columns;
}
} // namespace

HiveTable::HiveTable(
    SchemaTableName name,
    velox::RowTypePtr type,
    bool bucketed,
    bool includeHiddenColumns,
    folly::F14FastMap<std::string, velox::Variant> options,
    std::vector<std::string> partitionColumnNames,
    folly::F14FastMap<std::string, std::string> columnComments,
    std::optional<std::string> comment,
    std::vector<std::string> primaryKey)
    : Table(
          std::move(name),
          hive::makeColumns(
              type,
              bucketed,
              includeHiddenColumns,
              partitionColumnNames,
              std::move(columnComments)),
          std::move(options),
          std::move(comment),
          std::move(primaryKey)) {}

std::vector<std::string> HiveTable::ioColumnPriority() const {
  const auto* hiveLayout = primaryLayout()->asChecked<HiveTableLayout>();

  bool hasDs = false;
  bool hasTs = false;
  for (const auto* column : hiveLayout->hivePartitionColumns()) {
    hasDs |= column->name() == "ds";
    hasTs |= column->name() == "ts";
  }

  // ts (hourly) is finer-grained than ds (daily), so list it first.
  if (hasTs && hasDs) {
    return {"ts", "ds"};
  }
  if (hasDs) {
    return {"ds"};
  }
  return {};
}

namespace {
std::vector<velox::TypePtr> extractPartitionKeyTypes(
    const std::vector<const Column*>& partitionedByColumns) {
  std::vector<velox::TypePtr> types;
  types.reserve(partitionedByColumns.size());
  for (const auto* column : partitionedByColumns) {
    types.push_back(column->type());
  }
  return types;
}

velox::RowTypePtr toRowType(const std::vector<const Column*>& columns) {
  std::vector<std::string> names;
  names.reserve(columns.size());
  for (const auto* column : columns) {
    names.push_back(column->name());
  }
  return velox::ROW(std::move(names), extractPartitionKeyTypes(columns));
}

// Returns the bucketing of a table bucketed 'numBuckets' ways with Hive's hash,
// or nullptr if 'numBuckets' is not set.
velox::connector::hive::HiveBucketPropertyPtr makeBucketProperty(
    std::optional<int32_t> numBuckets,
    const std::vector<const Column*>& bucketedByColumns,
    const std::vector<const Column*>& sortedByColumns,
    const std::vector<SortOrder>& sortOrder) {
  if (!numBuckets.has_value()) {
    return nullptr;
  }
  const auto bucketedByType = toRowType(bucketedByColumns);
  std::vector<velox::connector::hive::HiveSortingColumnPtr> sortedBy;
  sortedBy.reserve(sortedByColumns.size());
  for (size_t i = 0; i < sortedByColumns.size(); ++i) {
    sortedBy.push_back(
        std::make_shared<velox::connector::hive::HiveSortingColumn>(
            sortedByColumns[i]->name(),
            velox::core::SortOrder(
                sortOrder[i].isAscending, sortOrder[i].isNullsFirst)));
  }
  return std::make_shared<velox::connector::hive::HiveBucketProperty>(
      velox::connector::hive::HiveBucketProperty::Kind::kHiveCompatible,
      numBuckets.value(),
      bucketedByType->names(),
      bucketedByType->children(),
      std::move(sortedBy));
}
} // namespace

HiveTableLayout::HiveTableLayout(
    const std::string& label,
    const Table* table,
    velox::connector::Connector* connector,
    std::vector<const Column*> columns,
    std::optional<int32_t> numPartitions,
    const std::vector<const Column*>& partitionedByColumns,
    const std::vector<const Column*>& sortedByColumns,
    const std::vector<SortOrder>& sortOrder,
    std::vector<const Column*> lookupKeys,
    std::vector<const Column*> hivePartitionedByColumns,
    velox::dwio::common::FileFormat fileFormat)
    : TableLayout(
          label,
          table,
          connector,
          std::move(columns),
          partitionedByColumns,
          sortedByColumns,
          sortOrder,
          std::move(lookupKeys),
          /*supportsScan=*/true),
      fileFormat_(fileFormat),
      hivePartitionColumns_(std::move(hivePartitionedByColumns)),
      hivePartitionColumnsType_(toRowType(hivePartitionColumns_)),
      partitionType_{
          numPartitions.has_value()
              ? std::make_shared<const HivePartitionType>(
                    numPartitions.value(),
                    extractPartitionKeyTypes(partitionedByColumns))
              : nullptr},
      bucketProperty_{makeBucketProperty(
          numPartitions,
          partitionedByColumns,
          sortedByColumns,
          sortOrder)} {}

velox::RowTypePtr HiveTableLayout::dataColumns() const {
  const auto& type = rowType();
  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  for (size_t i = 0; i < type->size(); ++i) {
    const auto& name = type->nameOf(i);
    const bool isPartitionColumn = std::ranges::any_of(
        hivePartitionColumns_,
        [&](const Column* column) { return column->name() == name; });
    if (!isPartitionColumn) {
      names.push_back(name);
      types.push_back(type->childAt(i));
    }
  }
  return velox::ROW(std::move(names), std::move(types));
}

// static
ColumnStatistics HiveTableLayout::bucketColumnStats(
    std::optional<int32_t> numBuckets,
    uint64_t numRows) {
  ColumnStatistics stats;
  stats.name = HiveTable::kBucket;
  if (!numBuckets.has_value()) {
    stats.nullPct = numRows > 0 ? 100.0f : 0.0f;
    stats.numDistinct = 0;
    return stats;
  }
  VELOX_CHECK_GT(*numBuckets, 0);
  stats.nonNull = true;
  stats.min = velox::Variant(int32_t{0});
  stats.max = velox::Variant(*numBuckets - 1);
  stats.numDistinct = std::min<uint64_t>(*numBuckets, numRows);
  stats.numValues = numRows;
  return stats;
}

// static
ColumnStatistics HiveTableLayout::pathColumnStats(
    int64_t numFiles,
    uint64_t numRows) {
  VELOX_CHECK_GT(numFiles, 0);
  ColumnStatistics stats;
  stats.name = HiveTable::kPath;
  stats.nonNull = true;
  stats.numDistinct = numFiles;
  stats.numValues = numRows;
  return stats;
}

// static
velox::Variant HiveTableLayout::partitionValueToVariant(
    std::string_view value,
    const velox::Type& type) {
  switch (type.kind()) {
    case velox::TypeKind::BOOLEAN:
      return velox::Variant(folly::to<bool>(value));
    case velox::TypeKind::TINYINT:
      return velox::Variant(folly::to<int8_t>(value));
    case velox::TypeKind::SMALLINT:
      return velox::Variant(folly::to<int16_t>(value));
    case velox::TypeKind::INTEGER:
      return velox::Variant(folly::to<int32_t>(value));
    case velox::TypeKind::BIGINT:
      return velox::Variant(folly::to<int64_t>(value));
    case velox::TypeKind::VARCHAR:
      return velox::Variant(std::string(value));
    default:
      VELOX_UNREACHABLE(
          "Unsupported partition column type: {}", type.toString());
  }
}

namespace {
velox::connector::hive::HiveColumnHandle::ColumnType columnType(
    const HiveTableLayout& layout,
    const facebook::axiom::connector::Column* column) {
  if (column->hidden()) {
    if (column->name() == HiveTable::kRowId) {
      return velox::connector::hive::HiveColumnHandle::ColumnType::kRowId;
    }
    if (column->name() == HiveTable::kRowNumber) {
      return velox::connector::hive::HiveColumnHandle::ColumnType::kRowIndex;
    }
    return velox::connector::hive::HiveColumnHandle::ColumnType::kSynthesized;
  }

  for (const auto& partitionColumn : layout.hivePartitionColumns()) {
    if (column->name() == partitionColumn->name()) {
      return velox::connector::hive::HiveColumnHandle::ColumnType::
          kPartitionKey;
    }
  }

  return velox::connector::hive::HiveColumnHandle::ColumnType::kRegular;
}

/// Adds input fields referenced by the given expression to 'names'.
void extractInputFields(
    const velox::core::TypedExprPtr& expr,
    std::unordered_set<std::string>& names) {
  if (expr->isFieldAccessKind()) {
    if (expr->inputs().empty() || expr->inputs()[0]->isInputKind()) {
      names.emplace(
          expr->asUnchecked<velox::core::FieldAccessTypedExpr>()->name());
    }
    return;
  }

  for (const auto& child : expr->inputs()) {
    extractInputFields(child, names);
  }
}

} // namespace

velox::connector::ColumnHandlePtr HiveTableLayout::createColumnHandle(
    const ConnectorSessionPtr& /*session*/,
    const std::string& columnName,
    std::vector<velox::common::Subfield> subfields,
    std::optional<velox::TypePtr> castToType,
    SubfieldMapping subfieldMapping) const {
  // castToType and subfieldMapping are not yet supported.
  VELOX_CHECK(!castToType.has_value());
  VELOX_CHECK(subfieldMapping.empty());
  auto* column = findColumn(columnName);
  VELOX_CHECK_NOT_NULL(
      column, "Column not found: {} in table {}", columnName, table().name());
  return std::make_shared<velox::connector::hive::HiveColumnHandle>(
      columnName,
      columnType(*this, column),
      column->type(),
      column->type(),
      std::move(subfields));
}

ConnectorReadHandlePtr HiveTableLayout::createReadHandle(
    const ConnectorSessionPtr& /*session*/,
    int32_t /*tableReferenceId*/,
    std::vector<velox::connector::ColumnHandlePtr> columnHandles,
    velox::core::ExpressionEvaluator& evaluator,
    std::vector<velox::core::TypedExprPtr> filters,
    std::vector<int32_t>& /*rejectedFilterIndices*/,
    velox::RowTypePtr dataColumns,
    std::optional<LookupKeys> lookupKeys) const {
  VELOX_CHECK(!lookupKeys.has_value(), "Hive does not support lookup keys");

  std::unordered_set<std::string> filterColumnNames;
  for (const auto& filter : filters) {
    extractInputFields(filter, filterColumnNames);
  }

  std::vector<velox::core::TypedExprPtr> remainingConjuncts;
  velox::common::SubfieldFilters subfieldFilters;
  double sampleRate = 1.0;
  for (auto& typedExpr : filters) {
    auto remaining = velox::exec::ExprToSubfieldFilterParser::extractFilters(
        typedExpr, &evaluator, subfieldFilters, sampleRate);

    if (remaining != nullptr) {
      remainingConjuncts.push_back(std::move(remaining));
    }
  }

  velox::core::TypedExprPtr remainingFilter;
  if (remainingConjuncts.size() == 1) {
    remainingFilter = std::move(remainingConjuncts[0]);
  } else if (remainingConjuncts.size() > 1) {
    remainingFilter = std::make_shared<velox::core::CallTypedExpr>(
        velox::BOOLEAN(), remainingConjuncts, velox::expression::kAnd);
  }

  folly::F14FastMap<std::string_view, velox::connector::ColumnHandlePtr>
      handlesByName;
  for (const auto& handle : columnHandles) {
    handlesByName.emplace(handle->name(), handle);
  }
  std::vector<velox::connector::hive::HiveColumnHandlePtr> filterColumnHandles;
  filterColumnHandles.reserve(filterColumnNames.size());
  for (const auto& name : filterColumnNames) {
    auto it = handlesByName.find(name);
    VELOX_CHECK(
        it != handlesByName.end(),
        "Column handle is missing for a filter column: {}",
        name);
    filterColumnHandles.emplace_back(
        velox::checkedPointerCast<
            const velox::connector::hive::HiveColumnHandle>(it->second));
  }

  const auto& tableName = table().name();
  return std::make_shared<ConnectorReadHandle>(
      std::make_shared<velox::connector::hive::HiveTableHandle>(
          connector()->connectorId(),
          tableName.table,
          std::move(subfieldFilters),
          remainingFilter,
          dataColumns ? dataColumns : rowType(),
          /*indexColumns=*/std::vector<std::string>{},
          serdeParameters(),
          filterColumnHandles,
          sampleRate,
          tableName.schema,
          /*dataColumnFieldIds=*/std::vector<int32_t>{},
          bucketProperty_,
          /*requiredSubfieldsComplete=*/true));
}

std::vector<const Column*> HiveTableLayout::nonPartitionFilterColumns(
    const velox::connector::hive::HiveTableHandle& handle) const {
  std::unordered_set<std::string> filterColumnNames;
  for (const auto& [subfield, filter] : handle.subfieldFilters()) {
    filterColumnNames.emplace(subfield.baseName());
  }
  if (handle.remainingFilter() != nullptr) {
    extractInputFields(handle.remainingFilter(), filterColumnNames);
  }

  folly::F14FastSet<std::string> partitionColumnNames;
  for (const auto* column : hivePartitionColumns_) {
    partitionColumnNames.insert(column->name());
  }

  std::vector<const Column*> filterColumns;
  for (const auto* column : columns()) {
    if (filterColumnNames.contains(column->name()) &&
        !partitionColumnNames.contains(column->name())) {
      filterColumns.push_back(column);
    }
  }
  return filterColumns;
}

folly::Expected<velox::common::SubfieldFilters, std::string>
HiveTableLayout::partitionFilters(
    const velox::connector::hive::HiveTableHandle& handle) const {
  if (handle.remainingFilter() != nullptr) {
    return folly::makeUnexpected(
        fmt::format(
            "filter is not a range filter on partition columns: {}",
            handle.remainingFilter()->toString()));
  }
  if (handle.sampleRate() < 1.0) {
    return folly::makeUnexpected(
        fmt::format(
            "scan reads a random sample of rows: sample rate {}",
            handle.sampleRate()));
  }
  velox::common::SubfieldFilters filters;
  for (const auto& [subfield, filter] : handle.subfieldFilters()) {
    if (!hivePartitionColumnsType_->containsChild(subfield.baseName())) {
      return folly::makeUnexpected(
          fmt::format(
              "filter reads a non-partition column: {}", subfield.baseName()));
    }
    filters.emplace(subfield.clone(), filter->clone());
  }
  return filters;
}

bool HiveTableLayout::hasOnlyPartitionFilters(
    const velox::connector::hive::HiveTableHandle& handle) const {
  return partitionFilters(handle).hasValue();
}

std::vector<std::string> HiveTableLayout::withFilterColumns(
    const velox::connector::hive::HiveTableHandle& handle,
    const std::vector<std::string>& requested,
    const std::function<bool(const std::string&)>& hasStats) const {
  std::vector<std::string> columnNames = requested;
  std::unordered_set<std::string> seen{requested.begin(), requested.end()};
  for (const auto* column : nonPartitionFilterColumns(handle)) {
    if (seen.insert(column->name()).second && hasStats(column->name())) {
      columnNames.emplace_back(column->name());
    }
  }
  return columnNames;
}

void trimColumnStats(FilteredTableStats& stats, size_t numColumns) {
  if (stats.columnStats.size() > numColumns) {
    stats.columnStats.erase(
        stats.columnStats.begin() + numColumns, stats.columnStats.end());
  }
}

namespace {

ColumnStatistics* findColumnStats(
    FilteredTableStats& stats,
    std::string_view name) {
  const auto it =
      std::ranges::find(stats.columnStats, name, &ColumnStatistics::name);
  return it == stats.columnStats.end() ? nullptr : &*it;
}

// Estimates 'filter' over a population of 'domainSize' values of 'name', each
// appearing once, between 'min' and 'max' when set. Its selectivity is the
// fraction of those values the filter keeps.
FilterEstimate estimateOverDomain(
    const FilterSelectivityEstimator& estimator,
    const velox::common::Filter& filter,
    const std::string& name,
    const velox::TypePtr& type,
    int64_t domainSize,
    std::optional<velox::Variant> min,
    std::optional<velox::Variant> max) {
  ColumnStatistics domainStats;
  domainStats.name = name;
  domainStats.nonNull = true;
  domainStats.min = std::move(min);
  domainStats.max = std::move(max);
  domainStats.numDistinct = domainSize;
  domainStats.numValues = domainSize;
  return estimator.estimate(
      {{name, &filter}}, {{name, {type.get(), domainStats}}});
}

// Returns the fraction of files a filter on "$bucket" keeps: of the files of
// bucketed partitions, the fraction of bucket identities it keeps; of the
// files of unbucketed partitions, whose "$bucket" is null, all or none. Refines
// the statistics of "$bucket" and, for a single bucketing key with a known
// distinct count, the key's, assuming uniform hashing.
double applyBucketFilter(
    const HiveTableLayout& layout,
    const velox::common::Filter& filter,
    int32_t numBuckets,
    FilteredTableStats& stats) {
  // Bucket identities are exact (0 to numBuckets - 1), not statistics, so the
  // filter is evaluated against them directly. A statistical estimate credits a
  // ruled-out filter with one value for possibly-stale statistics, and that
  // phantom value dilutes "$bucket" nulls with bucketed rows that cannot
  // exist.
  int64_t numKeptIdentities{0};
  std::optional<int32_t> keptMin;
  std::optional<int32_t> keptMax;
  for (int32_t bucket{0}; bucket < numBuckets; ++bucket) {
    if (filter.testInt64(bucket)) {
      ++numKeptIdentities;
      keptMin = keptMin.has_value() ? std::min(*keptMin, bucket) : bucket;
      keptMax = keptMax.has_value() ? std::max(*keptMax, bucket) : bucket;
    }
  }
  const double bucketedFraction =
      static_cast<double>(numKeptIdentities) / numBuckets;

  auto* bucketStats = findColumnStats(stats, HiveTable::kBucket);
  const double unbucketedShare =
      bucketStats != nullptr ? bucketStats->nullPct / 100.0 : 0.0;
  const double keptNullShare = filter.testNull() ? unbucketedShare : 0.0;
  const double fraction =
      (1 - unbucketedShare) * bucketedFraction + keptNullShare;
  const auto scaleDistinct = [bucketedFraction](int64_t& numDistinct) {
    numDistinct =
        static_cast<int64_t>(std::ceil(numDistinct * bucketedFraction));
  };
  if (bucketStats != nullptr) {
    if (numKeptIdentities > 0) {
      bucketStats->min = velox::Variant(*keptMin);
      bucketStats->max = velox::Variant(*keptMax);
    }
    if (bucketStats->numDistinct.has_value()) {
      scaleDistinct(*bucketStats->numDistinct);
    }
    bucketStats->numValues = static_cast<int64_t>(
        std::llround(bucketStats->numValues * bucketedFraction));
    bucketStats->nullPct = fraction > 0
        ? static_cast<float>(100 * keptNullShare / fraction)
        : 0.0f;
    bucketStats->nonNull = bucketStats->nonNull || !filter.testNull();
  }

  // Hive's partitionColumns() lists bucketing keys. Each value of a single key
  // maps to one bucket; with multiple keys, this applies to the full tuple.
  // Unbucketed files hold keys of every bucket.
  const auto& bucketingKeys = layout.partitionColumns();
  if (bucketingKeys.size() == 1 && unbucketedShare == 0) {
    auto* keyStats = findColumnStats(stats, bucketingKeys[0]->name());
    if (keyStats != nullptr && keyStats->numDistinct.has_value()) {
      scaleDistinct(*keyStats->numDistinct);
    }
  }

  return fraction;
}

// Returns the fraction of 'numFiles' files a filter on "$path" keeps.
double pathFilterFraction(
    const velox::common::Filter& filter,
    int64_t numFiles,
    const FilterSelectivityEstimator& estimator) {
  return estimateOverDomain(
             estimator,
             filter,
             HiveTable::kPath,
             velox::VARCHAR(),
             numFiles,
             /*min=*/std::nullopt,
             /*max=*/std::nullopt)
      .selectivity;
}

} // namespace

double HiveTableLayout::foldNonPartitionFilterStats(
    const velox::connector::hive::HiveTableHandle& handle,
    const FilterSelectivityEstimator& estimator,
    std::optional<int64_t> numFiles,
    FilteredTableStats& stats) const {
  folly::F14FastSet<std::string> partitionColumnNames;
  for (const auto* column : hivePartitionColumns_) {
    partitionColumnNames.insert(column->name());
  }

  // Partition-key subfield filters are already reflected in 'stats' (from
  // partition metadata); only the remaining single-column filters need
  // estimating.
  folly::F14FastMap<std::string, const velox::common::Filter*> dataFilters;
  for (const auto& [subfield, filter] : handle.subfieldFilters()) {
    const auto& name = subfield.baseName();
    if (!partitionColumnNames.contains(name)) {
      dataFilters.emplace(name, filter.get());
    }
  }

  // A file's "$path" determines its "$bucket", so the filters are not
  // independent: the files the narrower one keeps are assumed to lie within
  // the wider one's.
  double filesRead = 1.0;
  if (const auto bucket = dataFilters.find(HiveTable::kBucket);
      bucket != dataFilters.end() && numBuckets().has_value()) {
    filesRead = std::min(
        filesRead,
        applyBucketFilter(*this, *bucket->second, *numBuckets(), stats));
    dataFilters.erase(bucket);
  }
  if (const auto path = dataFilters.find(HiveTable::kPath);
      path != dataFilters.end() && numFiles.has_value()) {
    filesRead = std::min(
        filesRead, pathFilterFraction(*path->second, *numFiles, estimator));
    dataFilters.erase(path);
  }
  if (filesRead < 1.0) {
    if (auto* pathStats = findColumnStats(stats, HiveTable::kPath);
        pathStats != nullptr && numFiles.has_value()) {
      pathStats->numDistinct =
          static_cast<int64_t>(std::ceil(*numFiles * filesRead));
    }
    stats.numRows =
        static_cast<uint64_t>(std::llround(stats.numRows * filesRead));
    if (stats.numRawInputRows.has_value()) {
      stats.numRawInputRows = static_cast<uint64_t>(
          std::llround(*stats.numRawInputRows * filesRead));
    }
  }

  applyFilterEstimates(
      dataFilters, handle.remainingFilter(), columns(), estimator, stats);
  return filesRead;
}

std::string HiveDeleteWriteHandle::toString() const {
  if (filters_.empty()) {
    return fmt::format("drop all rows of {}", table_->name().toString());
  }

  // SubfieldFilters is unordered; sort by column so the description is stable.
  std::vector<std::pair<std::string_view, const velox::common::Filter*>>
      byColumn;
  byColumn.reserve(filters_.size());
  for (const auto& [subfield, filter] : filters_) {
    byColumn.emplace_back(subfield.baseName(), filter.get());
  }
  std::sort(
      byColumn.begin(),
      byColumn.end(),
      [](const auto& left, const auto& right) {
        return left.first < right.first;
      });

  std::vector<std::string> predicates;
  predicates.reserve(byColumn.size());
  for (const auto& [column, filter] : byColumn) {
    predicates.push_back(fmt::format("{} {}", column, filter->toString()));
  }

  return fmt::format(
      "drop partitions of {} matching {}",
      table_->name().toString(),
      fmt::join(predicates, " AND "));
}

namespace {
std::shared_ptr<velox::connector::hive::LocationHandle> makeLocationHandle(
    const std::string& targetDirectory,
    const std::optional<std::string>& writeDirectory,
    WriteKind kind) {
  return std::make_shared<velox::connector::hive::LocationHandle>(
      targetDirectory,
      writeDirectory.value_or(targetDirectory),
      kind == WriteKind::kCreate
          ? velox::connector::hive::LocationHandle::TableType::kNew
          : velox::connector::hive::LocationHandle::TableType::kExisting);
}

// Returns the filters selecting the partitions to remove, or why the rows the
// scan selects are not whole partitions. The partitions are resolved at commit
// by matching the scan's range filters against partition values.
// TODO: Support a remaining filter over partition columns alone, which also
// selects whole partitions but cannot be matched this way.
folly::Expected<velox::common::SubfieldFilters, std::string>
partitionDeleteFilters(
    const Table& table,
    const velox::connector::ConnectorTableHandlePtr& scanHandle) {
  return table.primaryLayout()->asChecked<HiveTableLayout>()->partitionFilters(
      *scanHandle->asChecked<velox::connector::hive::HiveTableHandle>());
}

} // namespace

ConnectorDeleteHandlePtr HiveConnectorMetadata::makeDeleteWriteHandle(
    const TablePtr& table,
    velox::common::SubfieldFilters filters) const {
  return std::make_shared<HiveDeleteWriteHandle>(table, std::move(filters));
}

TablePtr HiveConnectorMetadata::tableFromReadHandle(
    const ConnectorReadHandle& readHandle) {
  const auto* hiveScan =
      readHandle.veloxHandle()
          ->asChecked<velox::connector::hive::HiveTableHandle>();
  return findTable({hiveScan->dbName(), hiveScan->name()});
}

DeleteLayout HiveConnectorMetadata::deleteLayout(
    const ConnectorSessionPtr& session,
    const ConnectorReadHandlePtr& readHandle,
    bool exact) {
  ensureInitialized();
  VELOX_USER_CHECK_NOT_NULL(readHandle, "DELETE requires a scan of the table");
  auto table = tableFromReadHandle(*readHandle);
  VELOX_CHECK_NOT_NULL(table, "DELETE scan identifies an unknown table");
  checkTableWritable(*table);
  auto filters = partitionDeleteFilters(*table, readHandle->veloxHandle());
  if (exact && filters.hasValue()) {
    return DeleteLayout::metadata();
  }
  if (!table->rowIdColumns(WriteKind::kDelete).empty()) {
    if (auto layout = makeRowLevelDeleteLayout(session, table, *readHandle)) {
      return std::move(*layout);
    }
  }
  if (exact && filters.hasError()) {
    VELOX_USER_FAIL("DELETE must remove whole partitions: {}", filters.error());
  }
  VELOX_USER_FAIL("DELETE requires row-level support from the connector");
}

ConnectorDeleteHandlePtr HiveConnectorMetadata::beginDelete(
    const ConnectorSessionPtr& session,
    const ConnectorReadHandlePtr& readHandle,
    const DeleteLayout& layout,
    bool explain) {
  ensureInitialized();
  auto table = tableFromReadHandle(*readHandle);
  VELOX_CHECK_NOT_NULL(table, "DELETE scan identifies an unknown table");
  if (!layout.hasWriter()) {
    auto filters = partitionDeleteFilters(*table, readHandle->veloxHandle());
    VELOX_CHECK(filters.hasValue());
    return makeDeleteWriteHandle(table, std::move(filters.value()));
  }
  auto handle =
      makeRowLevelDeleteWriteHandle(session, table, *readHandle, explain);
  VELOX_CHECK_NOT_NULL(
      handle, "DELETE layout requests unsupported row-level DELETE");
  return handle;
}

ConnectorWriteHandlePtr HiveConnectorMetadata::beginWrite(
    const ConnectorSessionPtr& session,
    const TablePtr& table,
    WriteKind kind,
    bool explain) {
  ensureInitialized();
  VELOX_CHECK(
      kind == WriteKind::kCreate || kind == WriteKind::kInsert ||
          kind == WriteKind::kVectorIndexRefresh,
      "Only CREATE, INSERT and VECTOR_INDEX_REFRESH supported, not {}",
      WriteKindName::toName(kind));
  checkTableWritable(*table);
  const auto* hiveLayout = table->primaryLayout()->asChecked<HiveTableLayout>();
  auto storageFormat = hiveLayout->fileFormat();

  const auto& serdeParameters = hiveLayout->serdeParameters();

  velox::common::CompressionKind compressionKind;
  auto it =
      hiveLayout->table().options().find(HiveWriteOptions::kCompressionKind);
  if (it != hiveLayout->table().options().end()) {
    compressionKind =
        velox::common::stringToCompressionKind(it->second.value<std::string>());
  } else {
    compressionKind = velox::common::CompressionKind::CompressionKind_ZSTD;
  }

  std::vector<velox::connector::hive::HiveColumnHandlePtr> inputColumns;
  inputColumns.reserve(hiveLayout->rowType()->size());
  for (const auto& name : hiveLayout->rowType()->names()) {
    inputColumns.push_back(
        std::static_pointer_cast<
            const velox::connector::hive::HiveColumnHandle>(
            hiveLayout->createColumnHandle(session, name)));
  }

  // An explained plan is never executed and needs no place to write.
  // Resolving one is not free: it can leave state behind.
  auto locationHandle = explain
      ? makeLocationHandle(/*targetDirectory=*/"",
                           /*writeDirectory=*/std::nullopt,
                           kind)
      : makeLocationHandle(
            prepareWriteLocation(session, table->name()),
            makeStagingDirectory(table->name()),
            kind);

  using velox::connector::hive::HiveConfig;
  std::unordered_map<std::string, std::string> sessionOverrides;
  if (auto value = session->property(
          HiveConfig::kInsertExistingPartitionsBehaviorSession)) {
    sessionOverrides.emplace(
        HiveConfig::kInsertExistingPartitionsBehaviorSession, *value);
  }
  const velox::config::ConfigBase sessionConfig(std::move(sessionOverrides));
  const auto insertExistingPartitionsBehavior =
      kind == WriteKind::kVectorIndexRefresh
      ? HiveConfig::InsertExistingPartitionsBehavior::kOverwrite
      : HiveConfig(hiveConnector_->connectorConfig())
            .insertExistingPartitionsBehavior(&sessionConfig);

  auto veloxHandle =
      std::make_shared<velox::connector::hive::HiveInsertTableHandle>(
          inputColumns,
          std::move(locationHandle),
          insertExistingPartitionsBehavior,
          storageFormat,
          hiveLayout->bucketProperty(),
          compressionKind,
          serdeParameters);
  return std::make_shared<HiveConnectorWriteHandle>(
      std::move(veloxHandle),
      velox::exec::TableWriteTraits::outputType(std::nullopt),
      table,
      kind);
}

// static
folly::F14FastMap<std::string, PartitionWriteInfo> PartitionWriteInfo::parse(
    const std::vector<velox::RowVectorPtr>& results) {
  using velox::connector::hive::HiveCommitMessage;
  using velox::connector::hive::WriterParameters;
  static const auto kOverwrite = WriterParameters::updateModeToString(
      WriterParameters::UpdateMode::kOverwrite);

  folly::F14FastMap<std::string, PartitionWriteInfo> writeResult;
  for (const auto& result : results) {
    auto* fragments =
        result->childAt(1)->as<velox::SimpleVector<velox::StringView>>();
    for (velox::vector_size_t i = 0; i < result->size(); ++i) {
      if (fragments->isNullAt(i)) {
        continue;
      }
      folly::dynamic fragment;
      try {
        const auto value = fragments->valueAt(i);
        fragment =
            folly::parseJson(folly::StringPiece(value.data(), value.size()));
      } catch (const folly::json::parse_error& e) {
        VELOX_FAIL("Failed to parse write result fragment JSON: {}", e.what());
      }
      VELOX_CHECK_EQ(fragment.count(HiveCommitMessage::kName), 1);
      auto& info = writeResult[fragment[HiveCommitMessage::kName].asString()];
      info.rowCount +=
          fragment.getDefault(HiveCommitMessage::kRowCount, 0).asInt();
      info.size +=
          fragment.getDefault(HiveCommitMessage::kOnDiskDataSizeInBytes, 0)
              .asInt();
      info.rawSize +=
          fragment.getDefault(HiveCommitMessage::kInMemoryDataSizeInBytes, 0)
              .asInt();
      info.overwrite =
          fragment.getDefault(HiveCommitMessage::kUpdateMode, "").asString() ==
          kOverwrite;
      if (fragment.count(HiveCommitMessage::kFileWriteInfos)) {
        const auto& fileWriteInfos =
            fragment[HiveCommitMessage::kFileWriteInfos];
        info.fileCount += static_cast<int32_t>(fileWriteInfos.size());
        for (const auto& fileWriteInfo : fileWriteInfos) {
          auto targetFileName =
              fileWriteInfo.getDefault(HiveCommitMessage::kTargetFileName, "")
                  .asString();
          if (!targetFileName.empty()) {
            info.fileNames.push_back(std::move(targetFileName));
          }
        }
      }
    }
  }
  return writeResult;
}

std::vector<SortKey> SortKey::parse(const std::vector<std::string>& entries) {
  std::vector<SortKey> keys;
  keys.reserve(entries.size());
  for (const auto& entry : entries) {
    std::vector<std::string> parts;
    folly::split(' ', entry, parts, /*ignoreEmpty=*/true);
    VELOX_USER_CHECK(
        parts.size() == 1 || parts.size() == 2,
        "Invalid sorted_by entry: {}",
        entry);

    bool ascending = true;
    if (parts.size() == 2) {
      ascending = boost::iequals(parts[1], "ASC");
      VELOX_USER_CHECK(
          ascending || boost::iequals(parts[1], "DESC"),
          "Invalid sort direction: {}",
          parts[1]);
    }

    keys.push_back(
        SortKey{
            .column = parts[0],
            .order = SortOrder{
                .isAscending = ascending, .isNullsFirst = ascending}});
  }
  return keys;
}

std::vector<std::string> SortKey::toEntries(const std::vector<SortKey>& keys) {
  std::vector<std::string> entries;
  entries.reserve(keys.size());
  for (const auto& key : keys) {
    entries.push_back(
        key.order.isAscending ? key.column
                              : fmt::format("{} DESC", key.column));
  }
  return entries;
}

void HiveConnectorMetadata::validateOptions(
    const folly::F14FastMap<std::string, velox::Variant>& options) const {
  static const folly::F14FastSet<std::string_view> kAllowed = {
      HiveWriteOptions::kBucketedBy,
      HiveWriteOptions::kBucketCount,
      HiveWriteOptions::kPartitionedBy,
      HiveWriteOptions::kSortedBy,
      HiveWriteOptions::kFormat,
      HiveWriteOptions::kCompressionKind,
      HiveWriteOptions::kFieldDelim,
      HiveWriteOptions::kSerializationNullFormat,
  };

  for (auto& pair : options) {
    if (!kAllowed.contains(pair.first)) {
      VELOX_USER_FAIL("Option {} is not supported", pair.first);
    }
  }
}

} // namespace facebook::axiom::connector::hive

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

#include "axiom/connectors/tests/TestConnector.h"

#include <folly/String.h>
#include <folly/Synchronized.h>
#include <folly/coro/BlockingWait.h>
#include <algorithm>
#include <atomic>
#include <numeric>
#include <random>
#include <utility>

#include "axiom/connectors/tests/TestTableJson.h"
#include "velox/common/Casts.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/TableWriter.h"
#include "velox/exec/tests/utils/TestIndexStorageConnector.h"
#include "velox/tpch/gen/TpchGen.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::axiom::connector {

namespace {

// Keeps the table versions observed while planning one query.
class TestConnectorQueryState : public ConnectorQueryState {
 public:
  // Records a captured table version, or verifies it matches an earlier
  // observation in this query.
  void recordTableVersion(
      const SchemaTableName& tableName,
      TestTable::Version version) {
    auto versions = versions_.wlock();
    const auto [it, inserted] = versions->try_emplace(tableName, version);
    VELOX_USER_CHECK(
        inserted || it->second == version,
        "Table changed during planning: {}",
        tableName.toString());
  }

  // Returns the version observed for this name, or nullopt when no versioned
  // handle was created for it.
  std::optional<TestTable::Version> tableVersion(
      const SchemaTableName& tableName) const {
    auto versions = versions_.rlock();
    const auto it = versions->find(tableName);
    return it == versions->end() ? std::nullopt : std::optional{it->second};
  }

 private:
  // Table versions captured during planning.
  folly::Synchronized<folly::F14FastMap<SchemaTableName, TestTable::Version>>
      versions_;
};

} // namespace

std::shared_ptr<PartitionType> TestPartitionType::copartition(
    const PartitionType& other) const {
  const auto* otherTest = other.as<TestPartitionType>();
  if (otherTest == nullptr) {
    return nullptr;
  }
  if (partitionKeyTypes_.size() != otherTest->partitionKeyTypes_.size()) {
    return nullptr;
  }
  for (size_t i = 0; i < partitionKeyTypes_.size(); ++i) {
    if (!partitionKeyTypes_[i]->equivalent(*otherTest->partitionKeyTypes_[i])) {
      return nullptr;
    }
  }
  const auto fewerPartitions =
      std::min(numPartitions_, otherTest->numPartitions_);
  const auto morePartitions =
      std::max(numPartitions_, otherTest->numPartitions_);
  if (morePartitions % fewerPartitions != 0) {
    return nullptr;
  }
  return std::make_shared<TestPartitionType>(
      fewerPartitions, partitionKeyTypes_, inputType_);
}

std::shared_ptr<PartitionType> TestPartitionType::scaleDown(
    int32_t maxPartitions) const {
  VELOX_CHECK_GT(maxPartitions, 0);
  int32_t scaledPartitions = std::min(numPartitions_, maxPartitions);
  while (scaledPartitions > 1 && numPartitions_ % scaledPartitions != 0) {
    --scaledPartitions;
  }
  return std::make_shared<TestPartitionType>(
      scaledPartitions, partitionKeyTypes_, inputType_);
}

velox::core::PartitionFunctionSpecPtr TestPartitionType::makeSpec(
    const std::vector<velox::column_index_t>& channels,
    const std::vector<velox::VectorPtr>& constants,
    bool /*isLocal*/) const {
  return std::make_shared<velox::exec::HashPartitionFunctionSpec>(
      inputType_, channels, constants);
}

std::string TestPartitionType::toString() const {
  return fmt::format("{} test buckets", numPartitions_);
}

namespace {

// Extracts column names to include in EXPLAIN IO output from the options map.
folly::F14FastSet<std::string> extractExplainIoColumns(
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  auto it = options.find(std::string{TestConnectorMetadata::kExplainIo});
  if (it == options.end()) {
    return {};
  }
  auto names = it->second.array<std::string>();
  return {names.begin(), names.end()};
}

// Creates Column objects for a schema, marking specified columns with
// includeInExplainIo.
std::vector<std::unique_ptr<const Column>> makeColumnsWithExplainIo(
    const velox::RowTypePtr& schema,
    const folly::F14FastSet<std::string>& explainIoColumns,
    folly::F14FastMap<std::string, std::string> columnComments) {
  std::vector<std::unique_ptr<const Column>> columns;
  columns.reserve(schema->size());
  for (auto i = 0; i < schema->size(); ++i) {
    auto it = columnComments.find(schema->nameOf(i));
    columns.push_back(
        std::make_unique<const Column>(
            schema->nameOf(i),
            schema->childAt(i),
            /*hidden=*/false,
            /*includeInExplainIo=*/
            explainIoColumns.contains(schema->nameOf(i)),
            /*extraInfo=*/std::nullopt,
            /*comment=*/
            it == columnComments.end()
                ? std::nullopt
                : std::optional<std::string>(std::move(it->second))));
  }
  return columns;
}

std::vector<std::unique_ptr<const Column>> appendHiddenColumns(
    std::vector<std::unique_ptr<const Column>> columns,
    const velox::RowTypePtr& hiddenColumns) {
  for (auto i = 0; i < hiddenColumns->size(); ++i) {
    columns.emplace_back(
        std::make_unique<const Column>(
            hiddenColumns->nameOf(i),
            hiddenColumns->childAt(i),
            /*hidden=*/true));
  }
  return columns;
}

} // namespace

namespace {
std::vector<std::unique_ptr<const Column>> makeTestTableColumns(
    const velox::RowTypePtr& schema,
    const velox::RowTypePtr& hiddenColumns,
    const folly::F14FastMap<std::string, velox::Variant>& options,
    folly::F14FastMap<std::string, std::string> columnComments) {
  VELOX_USER_CHECK(
      !schema->containsChild(TestTable::kRowId),
      "Table schema declares reserved column: {}",
      TestTable::kRowId);
  VELOX_USER_CHECK(
      !hiddenColumns->containsChild(TestTable::kRowId),
      "Hidden columns declare reserved column: {}",
      TestTable::kRowId);
  auto columns = appendHiddenColumns(
      makeColumnsWithExplainIo(
          schema, extractExplainIoColumns(options), std::move(columnComments)),
      hiddenColumns);
  columns.emplace_back(
      std::make_unique<const Column>(
          std::string{TestTable::kRowId}, velox::BIGINT(), /*hidden=*/true));
  return columns;
}

bool extractCollectStatistics(
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  const auto it =
      options.find(std::string{TestConnectorMetadata::kCollectStatistics});
  return it == options.end() ? true : it->second.value<bool>();
}

// Returns the columns of 'schema' the 'partitioned_by' option of 'options'
// names, in its order, or no columns without the option.
velox::RowTypePtr extractPartitionColumns(
    const velox::RowTypePtr& schema,
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  const auto it =
      options.find(std::string{TestConnectorMetadata::kPartitionedBy});
  if (it == options.end()) {
    return velox::ROW({});
  }
  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  for (const auto& name : it->second.array<std::string>()) {
    VELOX_USER_CHECK(
        schema->containsChild(name), "Partition column not found: {}", name);
    names.push_back(name);
    types.push_back(schema->findChild(name));
  }
  return velox::ROW(std::move(names), std::move(types));
}

velox::RowTypePtr makeTestTableDataType(const velox::RowTypePtr& schema) {
  return schema->unionWith(TestTable::kRowId, velox::BIGINT());
}

uint64_t nextTestTableId() {
  static std::atomic<uint64_t> nextId{0};
  return nextId.fetch_add(1, std::memory_order_relaxed);
}

std::optional<TestTable::Version> makeTableVersion(
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  const auto it = options.find(std::string{TestConnectorMetadata::kVersioned});
  if (it == options.end() || !it->second.value<bool>()) {
    return std::nullopt;
  }
  return TestTable::Version{nextTestTableId(), 0};
}
} // namespace

TestTable::TestTable(
    SchemaTableName name,
    const velox::RowTypePtr& schema,
    const velox::RowTypePtr& hiddenColumns,
    TestConnector* connector,
    const folly::F14FastMap<std::string, velox::Variant>& options,
    std::optional<TestBucketSpec> bucketSpec,
    folly::F14FastMap<std::string, std::string> columnComments,
    std::optional<std::string> comment,
    std::vector<std::string> primaryKey)
    : Table(
          std::move(name),
          makeTestTableColumns(
              schema,
              hiddenColumns,
              options,
              std::move(columnComments)),
          options,
          std::move(comment),
          std::move(primaryKey)),
      connector_(connector),
      dataType_(makeTestTableDataType(schema)),
      version_(makeTableVersion(options)),
      collectStatistics_(extractCollectStatistics(options)),
      bucketSpec_(std::move(bucketSpec)),
      partitionColumns_(extractPartitionColumns(schema, options)) {
  VELOX_CHECK_NOT_NULL(connector);
  const auto& tableName = this->name().table;
  std::vector<const Column*> partitionColumns;
  std::shared_ptr<const PartitionType> partitionType;
  if (bucketSpec_.has_value()) {
    std::vector<velox::TypePtr> partitionKeyTypes;
    std::vector<velox::column_index_t> bucketChannels;
    for (const auto& columnName : bucketSpec_->bucketColumns) {
      auto* column = findColumn(columnName);
      VELOX_CHECK_NOT_NULL(
          column, "Bucket column does not exist: {}", columnName);
      partitionColumns.push_back(column);
      partitionKeyTypes.push_back(column->type());
      bucketChannels.push_back(dataType_->getChildIdx(columnName));
    }

    partitionType = std::make_shared<const TestPartitionType>(
        bucketSpec_->numBuckets, std::move(partitionKeyTypes), dataType_);
    partitionFunction_ =
        partitionType->makeSpec(bucketChannels, /*constants=*/{}, false)
            ->create(bucketSpec_->numBuckets, /*localExchange=*/false);
  }
  if (auto lookupIt =
          options.find(std::string{TestConnectorMetadata::kLookupKeys});
      lookupIt != options.end()) {
    std::vector<const Column*> lookupKeys;
    for (const auto& columnName : lookupIt->second.array<std::string>()) {
      const auto* column = findColumn(columnName);
      VELOX_USER_CHECK_NOT_NULL(
          column, "Lookup key names no column: {}", columnName);
      lookupKeys.push_back(column);
    }
    exportedLayout_ = std::make_unique<TestTableLayout>(
        tableName,
        this,
        connector_,
        allColumns(),
        std::move(lookupKeys),
        std::move(partitionColumns),
        std::move(partitionType));
  } else if (bucketSpec_.has_value()) {
    exportedLayout_ = std::make_unique<TestTableLayout>(
        tableName,
        this,
        connector_,
        allColumns(),
        std::move(partitionColumns),
        std::move(partitionType));
  } else {
    exportedLayout_ = std::make_unique<TestTableLayout>(
        tableName, this, connector_, allColumns());
  }
  layouts_.push_back(exportedLayout_.get());
  // Use the connector's parent pool if one was supplied (suite-scoped
  // fixtures with a standalone MemoryManager); otherwise fall back to the
  // global singleton.
  auto* tableRootPool = connector->tableRootPool();
  // Pool names must be unique within the parent, and the same table name may
  // occur in more than one schema or connector.
  const auto label = fmt::format(
      "{}.{}.{}", connector->connectorId(), this->name().schema, tableName);
  pool_ = tableRootPool != nullptr
      ? tableRootPool->addLeafChild(label + "_table")
      : velox::memory::memoryManager()->addLeafPool(label + "_table");
  columnTrackers_.resize(schema->size());
}

TestTable& TestTable::setStats(
    uint64_t numRows,
    const std::unordered_map<std::string, ColumnStatistics>& columnStats) {
  VELOX_CHECK_EQ(
      dataRows_,
      0,
      "Cannot use both setStats and addData on table '{}'.",
      name());
  VELOX_CHECK(
      collectStatistics_,
      "Cannot use setStats on a table that reports no statistics: {}",
      name().table);
  numRows_ = numRows;

  // Set or clear stats for all columns.
  for (const auto& [name, column] : columnMap()) {
    auto statsIt = columnStats.find(name);
    if (statsIt != columnStats.end()) {
      auto stats = std::make_unique<ColumnStatistics>(statsIt->second);
      if (stats->numDistinct.has_value()) {
        VELOX_CHECK_LE(
            stats->numDistinct.value(), numRows, "Column '{}'", name);
      }
      if (stats->nonNull) {
        VELOX_CHECK_EQ(stats->nullPct, 0, "Column '{}'", name);
      }
      if (stats->min.has_value() && stats->max.has_value()) {
        VELOX_CHECK(
            !(stats->max.value() < stats->min.value()),
            "Column '{}': min must not exceed max ({} vs. {})",
            name,
            stats->min.value().toJsonUnsafe(),
            stats->max.value().toJsonUnsafe());
      }
      const_cast<Column*>(column)->setStats(std::move(stats));
    } else {
      // Clear stats for columns not in columnStats.
      const_cast<Column*>(column)->setStats(
          std::make_unique<ColumnStatistics>());
    }
  }
  return *this;
}

namespace {

struct BucketedRows {
  velox::RowVectorPtr rows;
  int32_t bucketId;
};

std::vector<BucketedRows> splitByBucket(
    const velox::RowVectorPtr& input,
    velox::core::PartitionFunction& partitionFunction,
    int32_t numBuckets,
    velox::memory::MemoryPool* pool) {
  std::vector<uint32_t> bucketIds;
  if (auto single = partitionFunction.partition(*input, bucketIds);
      single.has_value()) {
    bucketIds.assign(input->size(), single.value());
  }
  VELOX_CHECK_EQ(bucketIds.size(), static_cast<size_t>(input->size()));

  std::vector<std::vector<velox::vector_size_t>> indicesPerBucket(numBuckets);
  for (velox::vector_size_t row = 0; row < input->size(); ++row) {
    indicesPerBucket[bucketIds[row]].push_back(row);
  }

  std::vector<BucketedRows> result;
  result.reserve(numBuckets);
  for (int32_t bucket = 0; bucket < numBuckets; ++bucket) {
    const auto& rows = indicesPerBucket[bucket];
    if (rows.empty()) {
      continue;
    }
    const auto rowCount = static_cast<velox::vector_size_t>(rows.size());
    auto indices = velox::allocateIndices(rowCount, pool);
    auto* indicesData = indices->asMutable<velox::vector_size_t>();
    std::copy(rows.begin(), rows.end(), indicesData);
    std::vector<velox::VectorPtr> wrappedChildren;
    wrappedChildren.reserve(input->childrenSize());
    for (auto& child : input->children()) {
      wrappedChildren.push_back(
          velox::BaseVector::wrapInDictionary(
              /*nulls=*/nullptr, indices, rowCount, child));
    }
    result.push_back(
        {std::make_shared<velox::RowVector>(
             pool,
             input->type(),
             /*nulls=*/nullptr,
             rowCount,
             std::move(wrappedChildren)),
         bucket});
  }
  return result;
}

} // namespace

void TestTable::addData(
    const velox::RowVectorPtr& data,
    bool collectColumnStatistics) {
  std::lock_guard lock{mutationMutex_};
  VELOX_CHECK_EQ(
      numRows_,
      0,
      "Cannot use both setStats and addData on table '{}'.",
      name());
  VELOX_CHECK(
      data->type()->equivalent(*type()),
      "appended data type {} must match table type {}",
      data->type(),
      type());
  VELOX_CHECK_GT(data->size(), 0, "Cannot append empty RowVector");
  auto copy = std::dynamic_pointer_cast<velox::RowVector>(
      velox::BaseVector::copy(*data, pool_.get()));
  auto rowIds = velox::BaseVector::create<velox::FlatVector<int64_t>>(
      velox::BIGINT(), copy->size(), pool_.get());
  for (velox::vector_size_t row = 0; row < copy->size(); ++row) {
    rowIds->set(row, nextRowId_++);
  }
  auto children = copy->children();
  children.push_back(std::move(rowIds));
  copy = std::make_shared<velox::RowVector>(
      pool_.get(), dataType_, copy->nulls(), copy->size(), std::move(children));
  if (partitionFunction_ != nullptr) {
    for (auto& bucketed : splitByBucket(
             copy, *partitionFunction_, bucketSpec_->numBuckets, pool_.get())) {
      data_.push_back(std::move(bucketed.rows));
      dataBucketIds_.push_back(bucketed.bucketId);
    }
  } else {
    data_.push_back(std::move(copy));
  }
  dataRows_ += data->size();
  if (version_.has_value()) {
    ++version_->dataVersion;
  }

  if (!collectColumnStatistics || !collectStatistics_) {
    return;
  }
  hasColumnStatistics_ = true;

  // Compute per-column statistics incrementally.
  const auto& rowType = type();
  for (auto i = 0; i < data->childrenSize(); ++i) {
    auto& tracker = columnTrackers_[i];
    tracker.append(*data->childAt(i));

    const auto& columnName = rowType->nameOf(i);
    const_cast<Column*>(columnMap().at(columnName))
        ->setStats(
            tracker.toColumnStatistics(dataRows_, data->childAt(i)->type()));
  }
}

void TestTable::stageData(
    int64_t writeId,
    const velox::RowVectorPtr& data,
    bool collectColumnStatistics) {
  std::lock_guard<std::mutex> l(stagedMutex_);
  staged_[writeId].push_back(
      {std::dynamic_pointer_cast<velox::RowVector>(
           velox::BaseVector::copy(*data, pool_.get())),
       collectColumnStatistics});
}

void TestTable::commitWrite(int64_t writeId) {
  std::vector<StagedData> staged;
  {
    std::lock_guard<std::mutex> l(stagedMutex_);
    auto it = staged_.find(writeId);
    if (it == staged_.end()) {
      return;
    }
    staged = std::move(it->second);
    staged_.erase(it);
  }
  for (const auto& [data, collectColumnStatistics] : staged) {
    addData(data, collectColumnStatistics);
  }
}

void TestTable::abortWrite(int64_t writeId) {
  std::lock_guard<std::mutex> l(stagedMutex_);
  staged_.erase(writeId);
}

std::optional<TestTable::Version> TestTable::version() const {
  std::lock_guard lock{mutationMutex_};
  return version_;
}

int64_t TestTable::deleteRows(
    const folly::F14FastSet<int64_t>& rowIds,
    std::optional<Version> expectedVersion) {
  std::lock_guard lock{mutationMutex_};
  if (expectedVersion.has_value()) {
    VELOX_USER_CHECK(
        expectedVersion == version_,
        "DELETE target changed after planning: {}",
        name().toString());
  }
  std::vector<velox::RowVectorPtr> keptData;
  std::vector<int32_t> keptBucketIds;
  int64_t numDeletedRows{0};

  for (size_t split = 0; split < data_.size(); ++split) {
    const auto& data = data_[split];
    const auto rowIdChannel = data->rowType()->getChildIdxIfExists(kRowId);
    VELOX_CHECK(
        rowIdChannel.has_value(),
        "Stored test data has no row ID column: {}",
        kRowId);
    velox::DecodedVector ids(*data->childAt(rowIdChannel.value()));
    std::vector<velox::vector_size_t> kept;
    kept.reserve(data->size());
    for (velox::vector_size_t row = 0; row < data->size(); ++row) {
      VELOX_CHECK(!ids.isNullAt(row), "Stored row ID is null: {}", kRowId);
      if (rowIds.contains(ids.valueAt<int64_t>(row))) {
        ++numDeletedRows;
      } else {
        kept.push_back(row);
      }
    }
    if (kept.empty()) {
      continue;
    }
    if (kept.size() == static_cast<size_t>(data->size())) {
      keptData.push_back(data);
    } else {
      const auto numKeptRows = static_cast<velox::vector_size_t>(kept.size());
      auto indices = velox::allocateIndices(numKeptRows, pool_.get());
      std::copy(
          kept.begin(), kept.end(), indices->asMutable<velox::vector_size_t>());
      std::vector<velox::VectorPtr> children;
      children.reserve(data->childrenSize());
      for (const auto& child : data->children()) {
        children.push_back(
            velox::BaseVector::wrapInDictionary(
                nullptr, indices, numKeptRows, child));
      }
      keptData.push_back(
          std::make_shared<velox::RowVector>(
              pool_.get(),
              data->type(),
              nullptr,
              numKeptRows,
              std::move(children)));
    }
    if (!dataBucketIds_.empty()) {
      keptBucketIds.push_back(dataBucketIds_[split]);
    }
  }

  data_ = std::move(keptData);
  dataBucketIds_ = std::move(keptBucketIds);
  dataRows_ -= numDeletedRows;
  if (numDeletedRows > 0 && version_.has_value()) {
    ++version_->dataVersion;
  }

  if (hasColumnStatistics_) {
    columnTrackers_.assign(type()->size(), {});
    for (const auto& data : data_) {
      for (velox::column_index_t column = 0; column < type()->size();
           ++column) {
        columnTrackers_[column].append(*data->childAt(column));
      }
    }
    for (velox::column_index_t column = 0; column < type()->size(); ++column) {
      const auto& name = type()->nameOf(column);
      const_cast<Column*>(columnMap().at(name))
          ->setStats(
              columnTrackers_[column].toColumnStatistics(
                  dataRows_, type()->childAt(column)));
    }
  }
  return numDeletedRows;
}

void TestTable::ColumnTracker::append(const velox::BaseVector& vector) {
  const auto& childType = vector.type();
  if (!childType->isFixedWidth()) {
    totalSizeInBytes += vector.estimateFlatSize();
  }

  for (auto i = 0; i < vector.size(); ++i) {
    if (vector.isNullAt(i)) {
      ++nullCount;
      continue;
    }

    if (childType->isPrimitiveType()) {
      distinctHashes.insert(vector.hashValueAt(i));
      auto value = vector.variantAt(i);
      if (!min.has_value() || value < min.value()) {
        min = value;
      }
      if (!max.has_value() || max.value() < value) {
        max = value;
      }
    }

    auto addLength = [&](int32_t length) {
      totalLength += length;
      maxLength = std::max(maxLength, length);
    };

    if (childType->isVarchar() || childType->isVarbinary()) {
      auto value =
          vector.as<velox::SimpleVector<velox::StringView>>()->valueAt(i);
      addLength(static_cast<int32_t>(value.size()));
    } else if (childType->isArray()) {
      auto* arrayVector = vector.wrappedVector()->as<velox::ArrayVector>();
      addLength(arrayVector->sizeAt(vector.wrappedIndex(i)));
    } else if (childType->isMap()) {
      auto* mapVector = vector.wrappedVector()->as<velox::MapVector>();
      addLength(mapVector->sizeAt(vector.wrappedIndex(i)));
    }
  }
}

std::unique_ptr<ColumnStatistics> TestTable::ColumnTracker::toColumnStatistics(
    uint64_t totalRows,
    const velox::TypePtr& type) const {
  auto stats = std::make_unique<ColumnStatistics>();
  stats->numValues = totalRows - nullCount;
  stats->nonNull = (nullCount == 0);
  stats->nullPct = totalRows > 0 ? 100.0f * nullCount / totalRows : 0;

  if (type->isPrimitiveType()) {
    stats->numDistinct = distinctHashes.size();
    stats->min = min;
    stats->max = max;
  }

  if (type->isVarchar() || type->isVarbinary() || type->isArray() ||
      type->isMap()) {
    stats->maxLength = maxLength;
    auto numNonNull = totalRows - nullCount;
    if (numNonNull > 0) {
      stats->avgLength = totalLength / numNonNull;
    }
  }

  if (!type->isFixedWidth() && totalRows > 0) {
    stats->avgSizeInBytes = totalSizeInBytes / totalRows;
  }

  return stats;
}

folly::coro::Task<SplitBatch> TestSplitSource::co_getSplits(
    uint32_t maxSplitCount) {
  SplitBatch batch;
  const auto end = std::min(
      nextOffset_ + static_cast<size_t>(maxSplitCount), dataIndices_.size());
  for (auto i = nextOffset_; i < end; ++i) {
    auto split =
        std::make_shared<TestConnectorSplit>(connectorId_, dataIndices_[i]);
    std::optional<int32_t> remotePartition;
    std::optional<int32_t> groupId;
    if (partitionType_ != nullptr) {
      VELOX_CHECK_LT(i, dataBucketIds_.size());
      groupId = dataBucketIds_[i] % partitionType_->numGroups();
      remotePartition = dataBucketIds_[i] % partitionType_->numPartitions();
    }
    batch.splits.push_back(
        Split{
            .connectorSplit = std::move(split),
            .remotePartition = remotePartition,
            .groupId = groupId});
  }
  nextOffset_ = end;
  batch.noMoreSplits = (nextOffset_ >= dataIndices_.size());
  co_return batch;
}

namespace {

const TestTable& findTestTableForHandle(
    TestConnectorMetadata& metadata,
    const velox::connector::ConnectorTableHandlePtr& tableHandle) {
  auto testHandle =
      velox::checkedPointerCast<const TestTableHandle>(tableHandle);
  auto table = metadata.findTable(testHandle->schemaTableName());
  VELOX_CHECK(table, "Table does not exist: {}", testHandle->name());
  return dynamic_cast<const TestTable&>(*table);
}

} // namespace

folly::coro::Task<std::vector<PartitionHandlePtr>>
TestSplitManager::co_listPartitions(
    const ConnectorSessionPtr& session,
    const ConnectorReadHandlePtr& readHandle,
    velox::core::ExpressionEvaluator& /*evaluator*/) {
  VELOX_CHECK_NOT_NULL(session);
  if (auto error = session->property(TestConfigProvider::kListPartitionsError);
      error.has_value() && !error->empty()) {
    VELOX_USER_FAIL("{}", *error);
  }

  const auto& testTable =
      findTestTableForHandle(metadata_, readHandle->veloxHandle());
  auto* testConnector =
      dynamic_cast<TestConnector*>(testTable.layouts().front()->connector());
  VELOX_CHECK_NOT_NULL(testConnector);
  if (const auto& inspector = testConnector->onListPartitions()) {
    inspector(*session);
  }
  if (!testTable.bucketSpec().has_value()) {
    co_return std::vector<PartitionHandlePtr>{
        std::make_shared<PartitionHandle>()};
  }
  const auto numBuckets = testTable.bucketSpec()->numBuckets;
  std::vector<PartitionHandlePtr> partitions;
  partitions.reserve(numBuckets);
  for (int32_t bucket = 0; bucket < numBuckets; ++bucket) {
    partitions.push_back(std::make_shared<TestPartitionHandle>(bucket));
  }
  co_return partitions;
}

std::shared_ptr<SplitSource> TestSplitManager::getSplitSource(
    const ConnectorSessionPtr& session,
    const ConnectorReadHandlePtr& readHandle,
    const std::vector<PartitionHandlePtr>& partitions,
    const std::shared_ptr<PartitionType>& partitionType,
    std::optional<double> samplePercentage) {
  VELOX_CHECK_NOT_NULL(session);
  const auto& veloxHandle = readHandle->veloxHandle();
  const auto& testTable = findTestTableForHandle(metadata_, veloxHandle);

  std::vector<size_t> dataIndices;
  std::vector<int32_t> dataBucketIds;
  if (testTable.bucketSpec().has_value()) {
    folly::F14FastSet<int32_t> selectedBuckets;
    for (const auto& partition : partitions) {
      auto testPartition =
          velox::checkedPointerCast<const TestPartitionHandle>(partition);
      selectedBuckets.insert(testPartition->bucketNumber);
    }
    const auto& bucketIds = testTable.dataBucketIds();
    for (size_t i = 0; i < bucketIds.size(); ++i) {
      if (selectedBuckets.contains(bucketIds[i])) {
        dataIndices.push_back(i);
        dataBucketIds.push_back(bucketIds[i]);
      }
    }
  } else {
    const auto numEntries = testTable.data().size();
    dataIndices.reserve(numEntries);
    for (size_t i = 0; i < numEntries; ++i) {
      dataIndices.push_back(i);
    }
  }

  if (samplePercentage.has_value()) {
    // Drop whole splits (one per data index) at enumeration time, so unselected
    // splits are never produced.
    const bool bucketed = !dataBucketIds.empty();

    const auto seed = folly::to<uint32_t>(
        session->property(TestConfigProvider::kSampleSeed).value());
    std::mt19937 rng(seed);
    std::bernoulli_distribution keep(*samplePercentage / 100.0);
    std::vector<size_t> sampledIndices;
    std::vector<int32_t> sampledBucketIds;
    for (size_t i = 0; i < dataIndices.size(); ++i) {
      if (keep(rng)) {
        sampledIndices.push_back(dataIndices[i]);
        if (bucketed) {
          sampledBucketIds.push_back(dataBucketIds[i]);
        }
      }
    }
    dataIndices = std::move(sampledIndices);
    dataBucketIds = std::move(sampledBucketIds);
  }

  return std::make_shared<TestSplitSource>(
      veloxHandle->connectorId(),
      std::move(dataIndices),
      std::move(dataBucketIds),
      partitionType);
}

std::shared_ptr<TestTable> TestConnectorMetadata::findTableInternal(
    const SchemaTableName& tableName) {
  auto it = tables_.find(tableName);
  if (it == tables_.end()) {
    return nullptr;
  }
  return it->second;
}

void TestTable::unlinkVectorIndex(std::string_view name) {
  const auto it = std::ranges::find_if(
      vectorIndexes_, [&](const auto& index) { return index->name == name; });
  VELOX_CHECK(it != vectorIndexes_.end(), "No vector index: {}", name);
  vectorIndexes_.erase(it);
}

std::unique_ptr<ConnectorQueryState> TestConnectorMetadata::makeQueryState(
    const ConnectorSession& session) const {
  return folly::to<bool>(
             session.property(TestConfigProvider::kValidateTableVersions)
                 .value_or("false"))
      ? std::make_unique<TestConnectorQueryState>()
      : nullptr;
}

TablePtr TestConnectorMetadata::findTable(const SchemaTableName& tableName) {
  if (auto table = findTableInternal(tableName)) {
    return table;
  }
  // The centroids table of an index: a table of no rows, which only a vector
  // search reads (see VectorIndex::centroidsTableName()).
  const auto centroids = VectorIndex::parseCentroidsTableName(tableName);
  if (!centroids.has_value()) {
    return nullptr;
  }
  const auto table = findTableInternal(centroids->first);
  if (table == nullptr) {
    return nullptr;
  }
  const auto index = table->findVectorIndex(centroids->second);
  if (index == nullptr) {
    return nullptr;
  }
  auto& centroidsTable = centroidsTables_[tableName];
  if (centroidsTable == nullptr) {
    centroidsTable = std::make_shared<TestTable>(
        tableName,
        index->centroidColumns(),
        velox::ROW({}),
        connector_,
        folly::F14FastMap<std::string, velox::Variant>{});
  }
  return centroidsTable;
}

void TestConnectorMetadata::setPushdownMatcher(PushdownMatcher matcher) {
  if (matcher == nullptr) {
    asyncPushdownMatcher_ = nullptr;
    return;
  }
  asyncPushdownMatcher_ = [matcher = std::move(matcher)](
                              ConnectorSessionPtr,
                              const optimizer::Node& offeredSubtree)
      -> folly::coro::Task<std::vector<PushdownRoot>> {
    co_return matcher(offeredSubtree);
  };
}

void TestConnectorMetadata::setAsyncPushdownMatcher(
    AsyncPushdownMatcher matcher) {
  asyncPushdownMatcher_ = std::move(matcher);
}

bool TestConnectorMetadata::isPushdownSupported() const {
  return asyncPushdownMatcher_ != nullptr;
}

folly::coro::Task<std::vector<PushdownRoot>> TestConnectorMetadata::co_pushdown(
    ConnectorSessionPtr session,
    const optimizer::Node& offeredSubtree) const {
  if (asyncPushdownMatcher_ != nullptr) {
    co_return co_await asyncPushdownMatcher_(
        std::move(session), offeredSubtree);
  }
  co_return {};
}

velox::TypePtr TestConnectorMetadata::findType(const SchemaTypeName& typeName) {
  auto it = types_.find(typeName);
  if (it != types_.end()) {
    return it->second;
  }
  return nullptr;
}

void TestConnectorMetadata::addType(
    const SchemaTypeName& typeName,
    velox::TypePtr type) {
  auto [_, inserted] = types_.emplace(typeName, std::move(type));
  VELOX_CHECK(inserted, "Type already registered: {}", typeName);
}

std::vector<SqlFunctionDefinitionPtr> TestConnectorMetadata::findFunction(
    const SchemaFunctionName& functionName) {
  auto it = functions_.find(functionName);
  if (it == functions_.end()) {
    return {};
  }
  return it->second;
}

void TestConnectorMetadata::addFunction(
    const SchemaFunctionName& functionName,
    SqlFunctionDefinition definition) {
  VELOX_CHECK(
      schemas_.contains(functionName.schema),
      "Schema not found: {}",
      functionName.schema);
  functions_[functionName].push_back(
      std::make_shared<const SqlFunctionDefinition>(std::move(definition)));
}

ProcedurePtr TestConnectorMetadata::findProcedure(
    const SchemaProcedureName& name) {
  auto it = procedures_.find(name);
  if (it == procedures_.end()) {
    return nullptr;
  }
  return it->second;
}

void TestConnectorMetadata::addProcedure(
    const SchemaProcedureName& name,
    Procedure procedure) {
  auto [_, inserted] = procedures_.emplace(
      name, std::make_shared<const Procedure>(std::move(procedure)));
  VELOX_CHECK(inserted, "Procedure already registered: {}", name);
}

ViewPtr TestConnectorMetadata::findView(const SchemaTableName& tableName) {
  auto it = views_.find(tableName);
  if (it == views_.end()) {
    return nullptr;
  }
  return std::make_shared<View>(it->first, it->second.type, it->second.text);
}

void TestConnectorMetadata::createView(
    const SchemaTableName& viewName,
    velox::RowTypePtr type,
    std::string_view text) {
  auto [_, inserted] = views_.emplace(
      viewName, ViewDefinition{std::move(type), std::string(text)});
  VELOX_CHECK(inserted, "View already exists: {}", viewName.toString());
}

bool TestConnectorMetadata::dropView(const SchemaTableName& viewName) {
  return views_.erase(viewName) == 1;
}

std::vector<std::string> TestConnectorMetadata::listSchemaNames(
    const ConnectorSessionPtr& /*session*/) {
  return {schemas_.begin(), schemas_.end()};
}

bool TestConnectorMetadata::schemaExists(
    const ConnectorSessionPtr& /*session*/,
    const std::string& schemaName) {
  return schemas_.contains(schemaName);
}

std::vector<std::string> TestConnectorMetadata::listTableNames(
    const ConnectorSessionPtr& /*session*/,
    const std::string& schemaName) {
  std::vector<std::string> result;
  result.reserve(tables_.size());
  for (const auto& [name, _] : tables_) {
    if (name.schema == schemaName) {
      result.push_back(name.table);
    }
  }
  return result;
}

void TestConnectorMetadata::createSchema(
    const ConnectorSessionPtr& /*session*/,
    const std::string& schemaName,
    bool ifNotExists,
    const folly::F14FastMap<std::string, velox::Variant>& /*properties*/) {
  auto [_, inserted] = schemas_.insert(schemaName);
  VELOX_USER_CHECK(
      inserted || ifNotExists, "Schema already exists: {}", schemaName);
}

void TestConnectorMetadata::dropSchema(
    const ConnectorSessionPtr& /*session*/,
    const std::string& schemaName,
    bool ifExists) {
  VELOX_USER_CHECK_NE(
      schemaName,
      std::string(kDefaultSchema),
      "Cannot drop the default schema");
  auto erased = schemas_.erase(schemaName);
  VELOX_USER_CHECK(
      erased == 1 || ifExists, "Schema does not exist: {}", schemaName);
}

namespace {
class TestDiscretePredicates : public DiscretePredicates {
 public:
  TestDiscretePredicates(
      std::vector<const Column*> columns,
      std::vector<velox::Variant> values)
      : DiscretePredicates(std::move(columns)), values_{std::move(values)} {}

  std::vector<velox::Variant> next() override {
    if (atEnd_) {
      return {};
    }

    atEnd_ = true;

    return std::move(values_);
  }

 private:
  bool atEnd_{false};
  std::vector<velox::Variant> values_;
};
} // namespace

void TestTableLayout::setDiscreteValues(
    const std::vector<std::string>& columnNames,
    const std::vector<velox::Variant>& values) {
  VELOX_CHECK(!columnNames.empty());

  for (const auto& value : values) {
    VELOX_CHECK_EQ(velox::TypeKind::ROW, value.kind());
    VELOX_CHECK_EQ(columnNames.size(), value.row().size());
  }

  std::vector<const Column*> columns;
  columns.reserve(columnNames.size());
  for (const auto& columnName : columnNames) {
    auto column = findColumn(columnName);
    VELOX_CHECK_NOT_NULL(
        column, "Column not found: {} in {}", columnName, label());
    columns.emplace_back(column);
  }

  discreteValueColumns_ = std::move(columns);
  discreteValues_ = values;
}

std::span<const Column* const> TestTableLayout::discretePredicateColumns()
    const {
  return discreteValueColumns_;
}

folly::coro::Task<std::unique_ptr<DiscretePredicates>>
TestTableLayout::co_discretePredicates(
    [[maybe_unused]] ConnectorSessionPtr session,
    std::vector<const Column*> columns,
    [[maybe_unused]] ConnectorReadHandlePtr readHandle,
    std::optional<DiscreteValueExtreme> extreme) const {
  auto* testConnector = dynamic_cast<TestConnector*>(connector());
  VELOX_CHECK_NOT_NULL(testConnector);
  if (const auto& inspector = testConnector->onDiscretePredicates()) {
    inspector(columns, extreme);
  }
  if (discreteValueColumns_.empty()) {
    co_return nullptr;
  }

  // TODO: Prune 'discreteValues_' by 'columns' and by the filters in
  // 'readHandle'. For now, list all recorded values; the caller re-applies its
  // filters over them.
  co_return std::make_unique<TestDiscretePredicates>(
      discreteValueColumns_, discreteValues_);
}

folly::coro::Task<void> TestTableLayout::co_checkVectorIndexCoverage(
    ConnectorSessionPtr /*session*/,
    ConnectorReadHandlePtr /*readHandle*/,
    velox::core::ExpressionEvaluator& /*evaluator*/,
    VectorIndexPtr index) const {
  auto* testConnector = dynamic_cast<TestConnector*>(connector());
  VELOX_CHECK_NOT_NULL(testConnector);
  const auto indexTable = std::dynamic_pointer_cast<const TestTable>(
      testConnector->metadata()->findTable(index->indexTable));
  VELOX_CHECK_NOT_NULL(
      indexTable,
      "Vector index table not found: {}",
      index->indexTable.toString());
  if (index->partitionColumns->size() == 0) {
    if (indexTable->numRows().value_or(0) == 0) {
      VELOX_USER_FAIL(
          "Vector index does not cover its table: {} of {}",
          index->name,
          table().name().toString());
    }
    co_return;
  }

  // The table's partitions and the index's are the ones setDiscreteValues
  // recorded.
  const auto* indexLayout =
      indexTable->primaryLayout()->asChecked<TestTableLayout>();
  for (const auto* layout : {this, indexLayout}) {
    if (!layout->discreteValueColumns_.empty()) {
      std::vector<std::string> names;
      for (const auto* column : layout->discreteValueColumns_) {
        names.push_back(column->name());
      }
      VELOX_CHECK(
          names == index->partitionColumns->names(),
          "Recorded partitions must be of the vector index's partition columns: {}",
          layout->table().name().toString());
    }
  }
  const auto& partitionColumns = *index->partitionColumns;
  for (const auto& partition : discreteValues_) {
    if (std::ranges::find(indexLayout->discreteValues_, partition) !=
        indexLayout->discreteValues_.end()) {
      continue;
    }
    std::vector<std::string> values;
    for (size_t i = 0; i < partition.row().size(); ++i) {
      const auto& value = partition.row()[i];
      values.push_back(
          fmt::format(
              "{}={}",
              partitionColumns.nameOf(i),
              value.isNull() ? "NULL"
                             : value.toString(partitionColumns.childAt(i))));
    }
    VELOX_USER_FAIL(
        "Vector index does not cover a partition the search reads: {} of {}, partition ({})",
        index->name,
        table().name().toString(),
        folly::join(", ", values));
  }
  co_return;
}

velox::connector::ColumnHandlePtr TestTableLayout::createColumnHandle(
    const ConnectorSessionPtr& /*session*/,
    const std::string& columnName,
    std::vector<velox::common::Subfield> /*subfields*/,
    std::optional<velox::TypePtr> castToType,
    SubfieldMapping /*subfieldMapping*/) const {
  auto column = findColumn(columnName);
  VELOX_CHECK_NOT_NULL(
      column, "Column {} not found in table {}", columnName, label());
  if (!supportsScan()) {
    VELOX_CHECK(
        !castToType.has_value(),
        "Cast of a lookup-only table column is not supported: {}",
        columnName);
    return std::make_shared<velox::exec::test::TestIndexColumnHandle>(
        columnName);
  }
  return std::make_shared<TestColumnHandle>(
      columnName, castToType.value_or(column->type()));
}

namespace {

// Returns an index table over 'table's rows whose hash keys are the columns
// 'keys', in order. The index table allocates from 'table's pool and keeps
// that pool alive.
std::shared_ptr<velox::exec::test::TestIndexTable> makeIndexTable(
    const TestTable& table,
    const std::vector<std::string>& keys) {
  // Members are destroyed in reverse order: the index table, then the pool.
  struct IndexTableAndPool {
    std::shared_ptr<velox::memory::MemoryPool> pool;
    std::shared_ptr<velox::exec::test::TestIndexTable> indexTable;
  };
  auto owner = std::make_shared<IndexTableAndPool>();
  owner->pool = table.pool();
  auto* pool = owner->pool.get();

  auto rows =
      velox::BaseVector::create<velox::RowVector>(table.dataType(), 0, pool);
  for (const auto& batch : table.data()) {
    rows->append(batch.get());
  }
  std::vector<velox::VectorPtr> keyColumns;
  std::vector<velox::TypePtr> keyTypes;
  keyColumns.reserve(keys.size());
  keyTypes.reserve(keys.size());
  for (const auto& key : keys) {
    keyColumns.push_back(rows->childAt(key));
    keyTypes.push_back(keyColumns.back()->type());
  }
  owner->indexTable = velox::exec::test::TestIndexTable::create(
      keys.size(),
      std::make_shared<velox::RowVector>(
          pool,
          velox::ROW(keys, std::move(keyTypes)),
          nullptr,
          rows->size(),
          std::move(keyColumns)),
      rows,
      *pool);
  return {owner, owner->indexTable.get()};
}

} // namespace

ConnectorReadHandlePtr TestTableLayout::createReadHandle(
    const ConnectorSessionPtr& session,
    int32_t tableReferenceId,
    std::vector<velox::connector::ColumnHandlePtr> columnHandles,
    velox::core::ExpressionEvaluator& /* evaluator */,
    std::vector<velox::core::TypedExprPtr> filters,
    std::vector<int32_t>& rejectedFilterIndices,
    velox::RowTypePtr /* dataColumns */,
    std::optional<LookupKeys> lookupKeys) const {
  VELOX_CHECK(
      supportsScan() || lookupKeys.has_value(),
      "Lookup-only table layout requires lookup keys: {}",
      label());
  VELOX_CHECK_NOT_NULL(session);
  const auto* testTable = velox::checkedPointerCast<const TestTable>(&table());
  if (auto* queryState = session->queryStateAs<TestConnectorQueryState>()) {
    if (const auto version = testTable->version(); version.has_value()) {
      queryState->recordTableVersion(testTable->name(), *version);
    }
  }
  auto* testConnector = dynamic_cast<TestConnector*>(connector());
  VELOX_CHECK_NOT_NULL(testConnector);
  if (const auto& inspector = testConnector->onCreateReadHandle()) {
    inspector(filters);
  }
  rejectedFilterIndices.resize(filters.size());
  std::iota(rejectedFilterIndices.begin(), rejectedFilterIndices.end(), 0);
  if (!supportsScan()) {
    return std::make_shared<ConnectorReadHandle>(
        std::make_shared<velox::exec::test::TestIndexTableHandle>(
            testConnector->connectorId(),
            makeIndexTable(*testTable, lookupKeys->equalityColumns),
            /*asyncLookup=*/false,
            /*needsIndexSplit=*/false,
            testTable->name().toString()));
  }
  return std::make_shared<ConnectorReadHandle>(
      std::make_shared<TestTableHandle>(
          *this, tableReferenceId, std::move(columnHandles)));
}

std::shared_ptr<TestTable> TestConnectorMetadata::addLookupTable(
    const std::string& name,
    const velox::RowTypePtr& schema,
    const std::vector<std::string>& lookupKeyNames,
    std::optional<TestBucketSpec> bucketSpec) {
  std::vector<velox::Variant> keys;
  keys.reserve(lookupKeyNames.size());
  for (const auto& keyName : lookupKeyNames) {
    keys.emplace_back(keyName);
  }

  SchemaTableName tableName{std::string(kDefaultSchema), name};
  schemas_.insert(tableName.schema);
  auto table = std::make_shared<TestTable>(
      tableName,
      schema,
      velox::ROW({}),
      connector_,
      folly::F14FastMap<std::string, velox::Variant>{
          {std::string(kLookupKeys), velox::Variant::array(std::move(keys))}},
      std::move(bucketSpec));
  auto [it, ok] = tables_.emplace(std::move(tableName), std::move(table));
  VELOX_CHECK(ok, "Table already exists: {}", it->first.toString());
  return it->second;
}

namespace {

// Returns the names TestConnector gives the codec table and the index table of
// the index 'name' of 'table', the same as local Hive's, e.g.
// products__product_index__codecs.
std::pair<SchemaTableName, SchemaTableName> storageTableNames(
    const SchemaTableName& table,
    std::string_view name) {
  return {
      {table.schema, fmt::format("{}__{}__codecs", table.table, name)},
      {table.schema, fmt::format("{}__{}__index", table.table, name)},
  };
}

} // namespace

void TestConnectorMetadata::createVectorIndex(
    TestTable& table,
    ResolvedVectorIndex index) {
  const auto& tableName = table.name();
  const auto& partitionColumns = table.partitionColumns();
  auto [codecTable, indexTable] = storageTableNames(tableName, index.name);
  auto codecDefinition =
      VectorIndex::codecTableDefinition(partitionColumns, /*properties=*/{});
  registerTable(
      std::make_shared<TestTable>(
          codecTable,
          codecDefinition.rowType(),
          velox::ROW({}),
          connector_,
          codecDefinition.properties,
          /*bucketSpec=*/std::nullopt,
          /*columnComments=*/folly::F14FastMap<std::string, std::string>{},
          /*comment=*/std::nullopt,
          std::move(codecDefinition.primaryKey)));
  addTable(
      indexTable,
      VectorIndex::indexTableType(partitionColumns),
      velox::ROW({}));
  table.linkVectorIndex(
      std::make_shared<const VectorIndex>(VectorIndex{
          .name = std::move(index.name),
          .keyColumn = std::move(index.keyColumn),
          .embeddingColumn = std::move(index.embeddingColumn),
          .partitionColumns = partitionColumns,
          .properties = std::move(index.properties),
          .codecTable = std::move(codecTable),
          .indexTable = std::move(indexTable),
      }));
}

std::shared_ptr<TestTable> TestConnectorMetadata::addTable(
    SchemaTableName tableName,
    const velox::RowTypePtr& schema,
    const velox::RowTypePtr& hiddenColumns,
    std::optional<TestBucketSpec> bucketSpec,
    folly::F14FastMap<std::string, std::string> columnComments) {
  return registerTable(
      std::make_shared<TestTable>(
          std::move(tableName),
          schema,
          hiddenColumns,
          connector_,
          folly::F14FastMap<std::string, velox::Variant>{},
          std::move(bucketSpec),
          std::move(columnComments)));
}

std::shared_ptr<TestTable> TestConnectorMetadata::registerTable(
    std::shared_ptr<TestTable> table) {
  auto name = table->name();
  schemas_.insert(name.schema);
  auto [it, ok] = tables_.emplace(std::move(name), std::move(table));
  VELOX_CHECK(ok, "Table already exists: {}", it->first.toString());
  return it->second;
}

namespace {

// Throws a user error if 'index' has properties for its storage tables, which
// the test connector's storage tables take none of.
void checkNoStorageProperties(const ResolvedVectorIndex& index) {
  VELOX_USER_CHECK(
      index.storageProperties.empty(),
      "TestConnector does not support vector index property: {}",
      index.storageProperties.begin()->first);
}

} // namespace

folly::coro::Task<TablePtr> TestConnectorMetadata::co_doCreateTable(
    ConnectorSessionPtr /*session*/,
    SchemaTableName tableName,
    TableDefinition definition,
    std::vector<ResolvedVectorIndex> vectorIndexes,
    bool ifNotExists,
    bool explain) {
  const auto rowType = definition.rowType();
  const auto& options = definition.properties;
  VELOX_USER_CHECK(
      schemas_.contains(tableName.schema),
      "Schema does not exist: {}",
      tableName.schema);

  if (tables_.contains(tableName)) {
    if (ifNotExists) {
      co_return nullptr;
    }
    VELOX_USER_FAIL("Table already exists: {}", tableName.toString());
  }

  for (const auto& [key, value] : options) {
    VELOX_USER_CHECK(
        key == kHidden || key == kExplainIo || key == kCollectStatistics ||
            key == kLookupKeys || key == kPartitionedBy || key == kVersioned,
        "TestConnector does not support CREATE TABLE property: {}",
        key);
  }

  // Parse optional 'hidden' property to add hidden VARCHAR columns.
  // Hidden columns are not part of the schema — they are created implicitly.
  velox::RowTypePtr hiddenColumns = velox::ROW({});
  auto hiddenIt = options.find(std::string{kHidden});
  if (hiddenIt != options.end()) {
    auto hiddenNames = hiddenIt->second.array<std::string>();
    folly::F14FastSet<std::string> seen;
    for (const auto& name : hiddenNames) {
      VELOX_USER_CHECK(!name.empty(), "Hidden column name cannot be empty");
      VELOX_USER_CHECK(
          seen.insert(name).second, "Duplicate hidden column: {}", name);
      VELOX_USER_CHECK(
          !rowType->containsChild(name),
          "Hidden column conflicts with schema column: {}",
          name);
    }

    hiddenColumns = velox::ROW(std::move(hiddenNames), velox::VARCHAR());
  }

  auto table = std::make_shared<TestTable>(
      tableName,
      rowType,
      hiddenColumns,
      connector_,
      options,
      /*bucketSpec=*/std::nullopt,
      definition.columnComments(),
      std::move(definition.comment),
      std::move(definition.primaryKey));
  // The table is created with its indexes or not at all.
  for (const auto& index : vectorIndexes) {
    checkNoStorageProperties(index);
    checkStorageTablesFree(tableName, index.name);
  }
  if (explain) {
    co_return table;
  }
  VELOX_CHECK(tables_.emplace(tableName, table).second);
  for (auto& index : vectorIndexes) {
    createVectorIndex(*table, std::move(index));
  }
  co_return table;
}

ConnectorWriteHandlePtr TestConnectorMetadata::beginWrite(
    const ConnectorSessionPtr& /*session*/,
    const TablePtr& table,
    WriteKind kind,
    bool /*explain*/) {
  auto insertHandle = std::make_shared<TestInsertTableHandle>(
      table->name(), kind, nextWriteId_++);
  return std::make_shared<ConnectorWriteHandle>(
      std::move(insertHandle),
      velox::exec::TableWriteTraits::outputType(std::nullopt));
}

DeleteLayout TestConnectorMetadata::deleteLayout(
    const ConnectorSessionPtr& /*session*/,
    const ConnectorReadHandlePtr& readHandle,
    bool /*exact*/) {
  const auto* testHandle =
      readHandle->veloxHandle()->asChecked<TestTableHandle>();
  const auto table = findTableInternal(testHandle->schemaTableName());
  VELOX_CHECK_NOT_NULL(
      table,
      "DELETE target does not exist: {}",
      testHandle->schemaTableName().toString());
  return table->rowLevelDeleteLayout();
}

ConnectorDeleteHandlePtr TestConnectorMetadata::beginDelete(
    const ConnectorSessionPtr& /*session*/,
    const ConnectorReadHandlePtr& readHandle,
    const DeleteLayout& layout,
    bool /*explain*/) {
  VELOX_CHECK(layout.hasWriter());
  const auto* testHandle =
      readHandle->veloxHandle()->asChecked<TestTableHandle>();
  return std::make_shared<ConnectorDeleteHandle>(
      std::make_shared<TestDeleteTableHandle>(testHandle->schemaTableName()),
      velox::exec::TableWriteTraits::outputType(std::nullopt));
}

RowsFuture TestConnectorMetadata::finishWrite(
    const ConnectorSessionPtr& session,
    const ConnectorWriteHandlePtr& handle,
    const std::vector<velox::RowVectorPtr>& writeResults,
    velox::RowVectorPtr /*groupingKeys*/,
    std::vector<std::vector<ColumnStatistics>> /*groupStats*/) {
  VELOX_CHECK_NOT_NULL(session);
  if (auto error = session->property(TestConfigProvider::kFinishWriteError);
      error.has_value() && !error->empty()) {
    VELOX_USER_FAIL("{}", *error);
  }

  const auto* testHandle =
      handle->veloxHandle()->asChecked<TestInsertTableHandle>();
  const auto table = findTableInternal(testHandle->tableName());
  VELOX_CHECK_NOT_NULL(
      table, "Table does not exist: {}", testHandle->tableName().toString());
  table->commitWrite(testHandle->writeId());

  int64_t rows = 0;
  velox::DecodedVector decoded;
  for (const auto& result : writeResults) {
    decoded.decode(*result->childAt(0));
    for (velox::vector_size_t i = 0; i < decoded.size(); ++i) {
      if (!decoded.isNullAt(i)) {
        rows += decoded.valueAt<int64_t>(i);
      }
    }
  }
  return folly::makeSemiFuture(std::optional<int64_t>{rows});
}

velox::ContinueFuture TestConnectorMetadata::abortWrite(
    const ConnectorSessionPtr& /*session*/,
    const ConnectorWriteHandlePtr& handle) noexcept try {
  const auto* testHandle =
      handle->veloxHandle()->asChecked<TestInsertTableHandle>();
  if (testHandle->kind() == WriteKind::kCreate) {
    dropTableIfExists(testHandle->tableName());
  } else if (const auto table = findTableInternal(testHandle->tableName())) {
    table->abortWrite(testHandle->writeId());
  }
  return {};
} catch (const std::exception& e) {
  LOG(ERROR) << e.what() << " while aborting write to TestConnector table";
  return folly::exception_wrapper{folly::current_exception()};
}

RowsFuture TestConnectorMetadata::finishDelete(
    const ConnectorSessionPtr& session,
    const ConnectorDeleteHandlePtr& handle,
    const std::vector<velox::RowVectorPtr>& deleteResults) {
  VELOX_CHECK_NOT_NULL(session);
  const auto* deleteHandle =
      handle->veloxHandle()->asChecked<TestDeleteTableHandle>();
  std::optional<TestTable::Version> expectedVersion;
  if (auto* queryState = session->queryStateAs<TestConnectorQueryState>()) {
    expectedVersion = queryState->tableVersion(deleteHandle->tableName());
  }

  folly::F14FastSet<int64_t> rowIds;
  std::vector<std::vector<int64_t>> writerRows;
  velox::DecodedVector decoded;
  for (const auto& result : deleteResults) {
    decoded.decode(
        *result->childAt(velox::core::TableWriteTraits::kFragmentChannel));
    for (velox::vector_size_t row = 0; row < decoded.size(); ++row) {
      if (decoded.isNullAt(row)) {
        continue;
      }
      const auto fragment = decoded.valueAt<velox::StringView>(row);
      std::vector<folly::StringPiece> values;
      folly::split(
          ',',
          folly::StringPiece{fragment.data(), fragment.size()},
          values,
          true);
      std::vector<int64_t> staged;
      staged.reserve(values.size());
      for (const auto& value : values) {
        auto rowId = folly::tryTo<int64_t>(value);
        VELOX_CHECK(
            rowId.hasValue(),
            "Invalid TestConnector row ID fragment: {}",
            value);
        rowIds.insert(rowId.value());
        staged.push_back(rowId.value());
      }
      writerRows.push_back(std::move(staged));
    }
  }
  auto table = findTableInternal(deleteHandle->tableName());
  VELOX_CHECK_NOT_NULL(
      table,
      "DELETE target does not exist: {}",
      deleteHandle->tableName().toString());
  if (const auto& inspector = connector_->onFinishDelete()) {
    inspector(writerRows);
  }
  const auto numDeletedRows = table->deleteRows(rowIds, expectedVersion);
  return folly::makeSemiFuture(std::optional<int64_t>{numDeletedRows});
}

velox::ContinueFuture TestConnectorMetadata::abortDelete(
    const ConnectorSessionPtr& /*session*/,
    const ConnectorDeleteHandlePtr& /*handle*/) noexcept {
  if (const auto& callback = connector_->onAbortDelete()) {
    callback();
  }
  return {};
}

void TestConnectorMetadata::checkStorageTablesFree(
    const SchemaTableName& tableName,
    std::string_view name) const {
  const auto [codecTable, indexTable] = storageTableNames(tableName, name);
  for (const auto& storageTable : {codecTable, indexTable}) {
    VELOX_USER_CHECK(
        !tables_.contains(storageTable),
        "Table already exists: {}",
        storageTable.toString());
  }
}

folly::coro::Task<bool> TestConnectorMetadata::co_doAddVectorIndex(
    ConnectorSessionPtr /*session*/,
    TablePtr table,
    ResolvedVectorIndex index,
    bool ifNotExists,
    bool explain) {
  if (table->findVectorIndex(index.name) != nullptr) {
    VELOX_USER_CHECK(
        ifNotExists,
        "Vector index already exists: {} of {}",
        index.name,
        table->name().toString());
    co_return false;
  }
  checkNoStorageProperties(index);
  checkStorageTablesFree(table->name(), index.name);
  if (!explain) {
    // 'table' is the caller's read-only view; the metadata owns the table.
    createVectorIndex(*tables_.at(table->name()), std::move(index));
  }
  co_return true;
}

namespace {

using TestTables =
    folly::F14FastMap<SchemaTableName, std::shared_ptr<TestTable>>;

// Drops the storage tables of 'index', an index of 'table', from 'tables', and
// its centroids table from 'centroidsTables'.
void dropStorageTables(
    TestTables& tables,
    TestTables& centroidsTables,
    const SchemaTableName& table,
    const VectorIndex& index) {
  tables.erase(index.codecTable);
  tables.erase(index.indexTable);
  centroidsTables.erase(VectorIndex::centroidsTableName(table, index.name));
}

} // namespace

bool TestConnectorMetadata::doDropVectorIndex(
    const ConnectorSessionPtr& /*session*/,
    const TablePtr& table,
    std::string_view name,
    bool ifExists,
    bool explain) {
  const auto index = table->findVectorIndex(name);
  if (index == nullptr) {
    VELOX_USER_CHECK(
        ifExists,
        "Vector index does not exist: {} of {}",
        name,
        table->name().toString());
    return false;
  }
  if (!explain) {
    // 'table' is the caller's read-only view; the metadata owns the table.
    tables_.at(table->name())->unlinkVectorIndex(name);
    dropStorageTables(tables_, centroidsTables_, table->name(), *index);
  }
  return true;
}

namespace {

// Throws a user error if 'tableName' is a storage table of a vector index of
// one of 'tables': it goes only with its index.
void checkNotVectorIndexStorage(
    const folly::F14FastMap<SchemaTableName, std::shared_ptr<TestTable>>&
        tables,
    const SchemaTableName& tableName) {
  for (const auto& [name, table] : tables) {
    for (const auto& index : table->vectorIndexes()) {
      for (const auto& storageTable : {index->codecTable, index->indexTable}) {
        VELOX_USER_CHECK(
            tableName != storageTable,
            "A vector index's storage table must be dropped with its index: {}, index {} of {}",
            tableName.toString(),
            index->name,
            name.toString());
      }
    }
  }
}

} // namespace

bool TestConnectorMetadata::dropTable(
    const ConnectorSessionPtr& /* session */,
    const SchemaTableName& tableName,
    bool ifExists,
    bool explain) {
  checkNotVectorIndexStorage(tables_, tableName);
  if (explain) {
    const bool exists = tables_.contains(tableName);
    if (!exists) {
      VELOX_USER_CHECK(
          ifExists, "Table doesn't exist: {}", tableName.toString());
    }
    return exists;
  }

  if (const auto it = tables_.find(tableName); it != tables_.end()) {
    for (const auto& index : it->second->vectorIndexes()) {
      dropStorageTables(tables_, centroidsTables_, tableName, *index);
    }
  }
  const bool dropped = tables_.erase(tableName) == 1;
  if (!ifExists) {
    VELOX_USER_CHECK(dropped, "Table doesn't exist: {}", tableName.toString());
  }

  return dropped;
}

folly::coro::Task<std::optional<bool>> TestConnectorMetadata::co_doAddColumn(
    ConnectorSessionPtr /* session */,
    SchemaTableName tableName,
    ColumnDefinition column,
    bool ifTableExists,
    bool ifNotExists,
    bool explain) {
  const auto& columnName = column.name;
  const auto& columnType = column.type;
  auto it = tables_.find(tableName);
  if (it == tables_.end()) {
    if (ifTableExists) {
      co_return std::nullopt;
    }
    VELOX_USER_FAIL("Table does not exist: {}", tableName.toString());
  }

  auto existingType = it->second->type();
  if (it->second->columnMap().contains(columnName)) {
    if (ifNotExists) {
      co_return false;
    }
    VELOX_USER_FAIL(
        "Column already exists in table {}: {}",
        tableName.toString(),
        columnName);
  }

  VELOX_CHECK(
      it->second->data().empty(),
      "Cannot add column to table '{}' that already has data",
      tableName.toString());

  if (explain) {
    co_return true;
  }

  auto newType = existingType->unionWith(columnName, columnType);

  std::vector<std::string> hiddenNames;
  std::vector<velox::TypePtr> hiddenTypes;
  folly::F14FastMap<std::string, std::string> columnComments;
  for (const auto* col : it->second->allColumns()) {
    if (col->hidden() && col->name() != TestTable::kRowId) {
      hiddenNames.push_back(col->name());
      hiddenTypes.push_back(col->type());
    }
    if (col->comment().has_value()) {
      columnComments.emplace(col->name(), col->comment().value());
    }
  }
  if (column.comment.has_value()) {
    columnComments.emplace(columnName, column.comment.value());
  }
  auto hiddenColumns =
      velox::ROW(std::move(hiddenNames), std::move(hiddenTypes));

  auto savedOptions = it->second->options();
  auto comment = it->second->comment();
  auto primaryKey = it->second->primaryKey();
  auto bucketSpec = it->second->bucketSpec();
  auto vectorIndexes = it->second->vectorIndexes();
  tables_.erase(it);

  auto newTable = std::make_shared<TestTable>(
      tableName,
      std::move(newType),
      std::move(hiddenColumns),
      connector_,
      std::move(savedOptions),
      std::move(bucketSpec),
      std::move(columnComments),
      std::move(comment),
      std::move(primaryKey));
  for (auto& index : vectorIndexes) {
    newTable->linkVectorIndex(std::move(index));
  }
  tables_[tableName] = std::move(newTable);
  co_return true;
}

void TestConnectorMetadata::appendData(
    const SchemaTableName& tableName,
    const velox::RowVectorPtr& data) {
  auto it = tables_.find(tableName);
  VELOX_CHECK(
      it != tables_.end(), "Table doesn't exist: {}", tableName.toString());
  it->second->addData(data);
}

void TestConnectorMetadata::setDiscreteValues(
    const SchemaTableName& tableName,
    const std::vector<std::string>& columnNames,
    const std::vector<velox::Variant>& values) {
  auto it = tables_.find(tableName);
  VELOX_CHECK(
      it != tables_.end(), "Table doesn't exist: {}", tableName.toString());

  it->second->setDiscreteValues(columnNames, values);
}

void TestConnectorMetadata::setStats(
    const SchemaTableName& tableName,
    uint64_t numRows,
    const std::unordered_map<std::string, ColumnStatistics>& columnStats) {
  auto it = tables_.find(tableName);
  VELOX_CHECK(
      it != tables_.end(), "Table doesn't exist: {}", tableName.toString());
  it->second->setStats(numRows, columnStats);
}

TestDataSource::TestDataSource(
    const velox::RowTypePtr& outputType,
    const velox::connector::ColumnHandleMap& handles,
    TablePtr table,
    velox::memory::MemoryPool* pool)
    : outputType_(outputType), pool_(pool) {
  auto maybeTable = velox::checkedPointerCast<const TestTable>(table);
  data_ = maybeTable->data();
  outputMappings_.reserve(outputType_->size());
  for (const auto& name : outputType->names()) {
    VELOX_CHECK(
        handles.contains(name),
        "no handle for output column {} for table {}",
        name,
        table->name().toString());
    auto handle = handles.find(name)->second;

    const auto idx =
        maybeTable->dataType()->getChildIdxIfExists(handle->name());
    VELOX_CHECK(
        idx.has_value(),
        "column '{}' not found in table '{}'.",
        handle->name(),
        table->name().toString());
    outputMappings_.emplace_back(idx.value());
  }
}

void TestDataSource::addSplit(
    std::shared_ptr<velox::connector::ConnectorSplit> split) {
  split_ = std::dynamic_pointer_cast<TestConnectorSplit>(split);
  VELOX_CHECK(split_, "Expected TestConnectorSplit");
  more_ = true;
}

std::optional<velox::RowVectorPtr> TestDataSource::next(
    uint64_t,
    velox::ContinueFuture&) {
  VELOX_CHECK(split_, "no split added to DataSource");

  if (!more_) {
    return nullptr;
  }
  more_ = false;

  VELOX_CHECK_LT(split_->index(), data_.size(), "split index out of bounds");
  auto vector = data_[split_->index()];

  completedRows_ += vector->size();
  completedBytes_ += vector->retainedSize();

  std::vector<velox::VectorPtr> children;
  children.reserve(outputMappings_.size());
  for (const auto idx : outputMappings_) {
    children.emplace_back(vector->childAt(idx));
  }

  return std::make_shared<velox::RowVector>(
      pool_, outputType_, nullptr, vector->size(), std::move(children));
}

void TestDataSource::addDynamicFilter(
    velox::column_index_t,
    const std::shared_ptr<velox::common::Filter>&) {
  VELOX_NYI("TestDataSource does not support dynamic filters");
}

std::unique_ptr<velox::connector::DataSource> TestConnector::createDataSource(
    const velox::RowTypePtr& outputType,
    const velox::connector::ConnectorTableHandlePtr& tableHandle,
    const velox::connector::ColumnHandleMap& columnHandles,
    velox::connector::ConnectorQueryCtx* connectorQueryCtx) {
  const auto* testHandle = tableHandle->asChecked<TestTableHandle>();
  auto table = metadata_->findTable(testHandle->schemaTableName());
  VELOX_CHECK(
      table,
      "cannot create data source for nonexistent table {}",
      tableHandle->name());
  return std::make_unique<TestDataSource>(
      outputType, columnHandles, table, connectorQueryCtx->memoryPool());
}

std::shared_ptr<velox::connector::IndexSource> TestConnector::createIndexSource(
    const velox::RowTypePtr& inputType,
    const std::vector<velox::core::IndexLookupConditionPtr>& joinConditions,
    const velox::RowTypePtr& outputType,
    const velox::connector::ConnectorTableHandlePtr& tableHandle,
    const velox::connector::ColumnHandleMap& columnHandles,
    velox::connector::ConnectorQueryCtx* connectorQueryCtx) {
  // The index handles TestTableLayout creates look up synchronously, so a
  // temporary TestIndexConnector without an executor serves.
  return velox::exec::test::TestIndexConnector(
             connectorId(), /*config=*/nullptr, /*executor=*/nullptr)
      .createIndexSource(
          inputType,
          joinConditions,
          outputType,
          tableHandle,
          columnHandles,
          connectorQueryCtx);
}

std::unique_ptr<velox::connector::DataSink> TestConnector::createDataSink(
    velox::RowTypePtr,
    velox::connector::ConnectorInsertTableHandlePtr tableHandle,
    velox::connector::ConnectorQueryCtx* connectorQueryCtx,
    velox::connector::CommitStrategy) {
  VELOX_CHECK(tableHandle, "table handle must be non-null");
  if (tableHandle->as<TestDeleteTableHandle>() != nullptr) {
    return std::make_unique<TestDeleteDataSink>();
  }
  const auto* testHandle = tableHandle->asChecked<TestInsertTableHandle>();
  auto table = metadata_->findTableInternal(testHandle->tableName());
  VELOX_CHECK(
      table,
      "cannot create data sink for nonexistent table {}",
      testHandle->tableName().toString());
  const auto collectColumnStatistics =
      connectorQueryCtx->sessionProperties()->get<bool>(
          TestConfigProvider::kCollectColumnStatistics, true);
  return std::make_unique<TestDataSink>(
      table, testHandle->writeId(), collectColumnStatistics);
}

std::shared_ptr<TestTable> TestConnector::addTable(
    SchemaTableName tableName,
    const velox::RowTypePtr& schema,
    const velox::RowTypePtr& hiddenColumns,
    std::optional<TestBucketSpec> bucketSpec,
    folly::F14FastMap<std::string, std::string> columnComments) {
  return metadata_->addTable(
      std::move(tableName),
      schema,
      hiddenColumns,
      std::move(bucketSpec),
      std::move(columnComments));
}

std::shared_ptr<TestTable> TestConnector::addTable(
    const std::string& name,
    const velox::RowTypePtr& schema,
    const folly::F14FastMap<std::string, velox::Variant>& options) {
  return addTable(name, TableDefinition::create(schema, options));
}

std::shared_ptr<TestTable> TestConnector::addTable(
    const std::string& name,
    TableDefinition definition) {
  const SchemaTableName tableName{std::string(kDefaultSchema), name};
  folly::coro::blockingWait(metadata_->co_createTable(
      nullptr,
      tableName,
      std::move(definition),
      /*ifNotExists=*/false,
      /*explain=*/false));
  return metadata_->findTableInternal(tableName);
}

std::shared_ptr<TestTable> TestConnector::addPartitionedTable(
    const std::string& name,
    const velox::RowTypePtr& schema,
    const std::vector<std::string>& partitionColumns) {
  std::vector<velox::Variant> names;
  names.reserve(partitionColumns.size());
  for (const auto& column : partitionColumns) {
    names.emplace_back(column);
  }
  return addTable(
      name,
      schema,
      {{std::string(TestConnectorMetadata::kPartitionedBy),
        velox::Variant::array(std::move(names))}});
}

VectorIndexPtr TestConnector::addVectorIndex(
    const std::string& tableName,
    VectorIndexDefinition definition) {
  const SchemaTableName table{std::string(kDefaultSchema), tableName};
  const auto name = definition.name;
  folly::coro::blockingWait(metadata_->co_addVectorIndex(
      nullptr,
      table,
      std::move(definition),
      /*ifTableExists=*/false,
      /*ifNotExists=*/false,
      /*explain=*/false));
  return metadata_->findTable(table)->findVectorIndex(name);
}

std::shared_ptr<TestTable> TestConnector::findTable(
    const SchemaTableName& tableName) {
  return metadata_->findTableInternal(tableName);
}

bool TestConnector::dropTableIfExists(const SchemaTableName& name) {
  return metadata_->dropTableIfExists(name);
}

void TestConnector::registerSerDe() {
  static bool registered = false;
  if (registered) {
    return;
  }
  TestTableHandle::registerSerDe();
  TestColumnHandle::registerSerDe();
  TestConnectorSplit::registerSerDe();
  TestInsertTableHandle::registerSerDe();
  velox::exec::test::TestIndexTableHandle::registerSerDe();
  velox::exec::test::TestIndexColumnHandle::registerSerDe();
  registered = true;
}

void TestConnector::addTpchTables() {
  for (auto table : velox::tpch::tables) {
    addTable(
        std::string(velox::tpch::toTableName(table)),
        velox::tpch::getTableSchema(table));
  }
}

namespace {

// TPC-H column statistics for 'table' at 'scaleFactor', following the TPC-H
// spec. Dates and discrete domains are scale-invariant; key counts scale with
// the row count, and foreign-key columns take the referenced table's key
// range.
std::unordered_map<std::string, connector::ColumnStatistics> tpchColumnStats(
    velox::tpch::Table table,
    double scaleFactor) {
  using velox::tpch::getRowCount;
  using velox::tpch::Table;

  const int64_t supplierRows = getRowCount(Table::TBL_SUPPLIER, scaleFactor);
  const int64_t partRows = getRowCount(Table::TBL_PART, scaleFactor);
  const int64_t partsuppRows = getRowCount(Table::TBL_PARTSUPP, scaleFactor);
  const int64_t customerRows = getRowCount(Table::TBL_CUSTOMER, scaleFactor);
  const int64_t ordersRows = getRowCount(Table::TBL_ORDERS, scaleFactor);
  const int64_t lineitemRows = getRowCount(Table::TBL_LINEITEM, scaleFactor);
  const int64_t numRows = getRowCount(table, scaleFactor);

  // The o_orderkey domain is sparse: keys span roughly four times the orders
  // row count.
  const int64_t orderKeyMax = 4 * ordersRows;

  auto distinct = [&](int64_t count) {
    connector::ColumnStatistics statistics;
    statistics.nonNull = true;
    statistics.numValues = numRows;
    statistics.numDistinct = std::min<int64_t>(count, numRows);
    return statistics;
  };

  auto ranged = [&](int64_t count, velox::Variant min, velox::Variant max) {
    auto statistics = distinct(count);
    statistics.min = std::move(min);
    statistics.max = std::move(max);
    return statistics;
  };

  auto asInt32 = [](int32_t value) { return velox::Variant(value); };
  auto asInt64 = [](int64_t value) { return velox::Variant(value); };
  auto asDouble = [](double value) { return velox::Variant(value); };
  auto asString = [](const char* value) {
    return velox::Variant(std::string{value});
  };
  auto date = [](const char* text) {
    return velox::Variant(velox::DATE()->toDays(text));
  };

  switch (table) {
    case Table::TBL_REGION:
      return {
          {"r_regionkey", ranged(5, asInt64(0), asInt64(4))},
          {"r_name", ranged(5, asString("AFRICA"), asString("MIDDLE EAST"))},
          {"r_comment", distinct(5)}};
    case Table::TBL_NATION:
      return {
          {"n_nationkey", ranged(25, asInt64(0), asInt64(24))},
          {"n_name", ranged(25, asString("ALGERIA"), asString("VIETNAM"))},
          {"n_regionkey", ranged(5, asInt64(0), asInt64(4))},
          {"n_comment", distinct(25)}};
    case Table::TBL_SUPPLIER:
      return {
          {"s_suppkey",
           ranged(supplierRows, asInt64(1), asInt64(supplierRows))},
          {"s_name", distinct(supplierRows)},
          {"s_address", distinct(supplierRows)},
          {"s_nationkey", ranged(25, asInt64(0), asInt64(24))},
          {"s_phone", distinct(supplierRows)},
          {"s_acctbal",
           ranged(supplierRows, asDouble(-999.99), asDouble(9999.99))},
          {"s_comment", distinct(supplierRows)}};
    case Table::TBL_PART:
      return {
          {"p_partkey", ranged(partRows, asInt64(1), asInt64(partRows))},
          {"p_name", distinct(partRows)},
          {"p_mfgr",
           ranged(5, asString("Manufacturer#1"), asString("Manufacturer#5"))},
          {"p_brand", ranged(25, asString("Brand#11"), asString("Brand#55"))},
          {"p_type",
           ranged(
               150,
               asString("ECONOMY ANODIZED BRASS"),
               asString("STANDARD POLISHED TIN"))},
          {"p_size", ranged(50, asInt32(1), asInt32(50))},
          {"p_container",
           ranged(40, asString("JUMBO BAG"), asString("WRAP PKG"))},
          {"p_retailprice",
           ranged(partRows, asDouble(901.0), asDouble(2098.99))},
          {"p_comment", distinct(partRows)}};
    case Table::TBL_PARTSUPP:
      return {
          {"ps_partkey", ranged(partRows, asInt64(1), asInt64(partRows))},
          {"ps_suppkey",
           ranged(supplierRows, asInt64(1), asInt64(supplierRows))},
          {"ps_availqty", ranged(9999, asInt32(1), asInt32(9999))},
          {"ps_supplycost", ranged(100000, asDouble(1.0), asDouble(1000.0))},
          {"ps_comment", distinct(partsuppRows)}};
    case Table::TBL_CUSTOMER:
      return {
          {"c_custkey",
           ranged(customerRows, asInt64(1), asInt64(customerRows))},
          {"c_name", distinct(customerRows)},
          {"c_address", distinct(customerRows)},
          {"c_nationkey", ranged(25, asInt64(0), asInt64(24))},
          {"c_phone", distinct(customerRows)},
          {"c_acctbal",
           ranged(customerRows, asDouble(-999.99), asDouble(9999.99))},
          {"c_mktsegment",
           ranged(5, asString("AUTOMOBILE"), asString("MACHINERY"))},
          {"c_comment", distinct(customerRows)}};
    case Table::TBL_ORDERS:
      return {
          {"o_orderkey", ranged(ordersRows, asInt64(1), asInt64(orderKeyMax))},
          // Only about two thirds of customers place orders.
          {"o_custkey",
           ranged(2 * customerRows / 3, asInt64(1), asInt64(customerRows))},
          {"o_orderstatus", ranged(3, asString("F"), asString("P"))},
          {"o_totalprice",
           ranged(ordersRows, asDouble(857.71), asDouble(600000.0))},
          {"o_orderdate", ranged(2406, date("1992-01-01"), date("1998-08-02"))},
          {"o_orderpriority",
           ranged(5, asString("1-URGENT"), asString("5-LOW"))},
          {"o_clerk", distinct(std::max<int64_t>(1, 1000 * scaleFactor))},
          {"o_shippriority", distinct(1)},
          {"o_comment", distinct(ordersRows)}};
    case Table::TBL_LINEITEM:
      return {
          {"l_orderkey", ranged(ordersRows, asInt64(1), asInt64(orderKeyMax))},
          {"l_partkey", ranged(partRows, asInt64(1), asInt64(partRows))},
          {"l_suppkey",
           ranged(supplierRows, asInt64(1), asInt64(supplierRows))},
          {"l_linenumber", ranged(7, asInt32(1), asInt32(7))},
          {"l_quantity", ranged(50, asDouble(1.0), asDouble(50.0))},
          {"l_extendedprice",
           ranged(lineitemRows, asDouble(901.0), asDouble(104949.5))},
          {"l_discount", ranged(11, asDouble(0.0), asDouble(0.10))},
          {"l_tax", ranged(9, asDouble(0.0), asDouble(0.08))},
          {"l_returnflag", ranged(3, asString("A"), asString("R"))},
          {"l_linestatus", ranged(2, asString("F"), asString("O"))},
          {"l_shipdate", ranged(2526, date("1992-01-02"), date("1998-12-01"))},
          {"l_commitdate",
           ranged(2466, date("1992-01-31"), date("1998-10-31"))},
          {"l_receiptdate",
           ranged(2554, date("1992-01-03"), date("1998-12-31"))},
          {"l_shipinstruct",
           ranged(4, asString("COLLECT COD"), asString("TAKE BACK RETURN"))},
          {"l_shipmode", ranged(7, asString("AIR"), asString("TRUCK"))},
          {"l_comment", distinct(lineitemRows)}};
  }
  VELOX_UNREACHABLE();
}

} // namespace

void TestConnector::addTpchTables(double scaleFactor) {
  VELOX_CHECK_GT(scaleFactor, 0, "TPC-H scale factor must be positive");
  for (auto table : velox::tpch::tables) {
    const auto name = std::string(velox::tpch::toTableName(table));
    addTable(name, velox::tpch::getTableSchema(table));
    setStats(
        name,
        velox::tpch::getRowCount(table, scaleFactor),
        tpchColumnStats(table, scaleFactor));
  }
}

void TestConnector::createView(
    const SchemaTableName& viewName,
    velox::RowTypePtr type,
    std::string_view text) {
  metadata_->createView(viewName, std::move(type), text);
}

bool TestConnector::dropView(const SchemaTableName& viewName) {
  return metadata_->dropView(viewName);
}

void TestConnector::appendData(
    const SchemaTableName& tableName,
    const velox::RowVectorPtr& data) {
  metadata_->appendData(tableName, data);
}

void TestConnector::setDiscreteValues(
    const SchemaTableName& tableName,
    const std::vector<std::string>& columnNames,
    const std::vector<velox::Variant>& values) {
  metadata_->setDiscreteValues(tableName, columnNames, values);
}

void TestConnector::setStats(
    const SchemaTableName& tableName,
    uint64_t numRows,
    const std::unordered_map<std::string, ColumnStatistics>& columnStats) {
  metadata_->setStats(tableName, numRows, columnStats);
}

std::shared_ptr<velox::connector::Connector> TestConnectorFactory::newConnector(
    const std::string& id,
    std::shared_ptr<const velox::config::ConfigBase> config,
    folly::Executor*,
    folly::Executor*) {
  auto connector = std::make_shared<TestConnector>(id, config);
  if (config != nullptr) {
    TestTableJson::loadFromConfig(*connector, *config);
  }
  return connector;
}

void TestDataSink::appendData(velox::RowVectorPtr vector) {
  if (vector) {
    table_->stageData(writeId_, vector, collectColumnStatistics_);
  }
}

void TestDeleteDataSink::appendData(velox::RowVectorPtr vector) {
  if (!vector) {
    return;
  }
  VELOX_CHECK_GT(vector->childrenSize(), 0);
  VELOX_CHECK_EQ(
      vector->rowType()->nameOf(0),
      TestTable::kRowId,
      "A delete writer receives the row IDs first");
  velox::DecodedVector decoded(*vector->childAt(0));
  for (velox::vector_size_t row = 0; row < decoded.size(); ++row) {
    VELOX_CHECK(!decoded.isNullAt(row));
    rowIds_.push_back(decoded.valueAt<int64_t>(row));
  }
}

std::vector<std::string> TestDeleteDataSink::close() {
  if (rowIds_.empty()) {
    return {};
  }
  return {folly::join(',', rowIds_)};
}

} // namespace facebook::axiom::connector

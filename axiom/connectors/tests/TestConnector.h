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

#include <mutex>

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <atomic>
#include <functional>
#include <mutex>
#include "axiom/common/SchemaTableName.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "velox/core/ITypedExpr.h"
#include "velox/core/PlanNode.h"

namespace facebook::axiom::connector {

class TestConnector;

/// Hash-bucketing spec for a TestTable. Routes appended rows into buckets
/// using a generic hash partition function over 'bucketColumns'. The
/// partitioning is connector-agnostic and does not depend on the Hive
/// connector.
struct TestBucketSpec {
  std::vector<std::string> bucketColumns;
  int32_t numBuckets;
};

/// PartitionType used by TestConnector for bucketed tables. Two
/// TestPartitionTypes are compatible iff their partition-key types match and
/// one numPartitions divides the other; the result of copartition is the side
/// with fewer partitions. scaleDown returns the largest divisor of
/// numPartitions that is <= maxPartitions. makeSpec returns a generic
/// HashPartitionFunctionSpec.
class TestPartitionType : public PartitionType {
 public:
  TestPartitionType(
      int32_t numPartitions,
      std::vector<velox::TypePtr> partitionKeyTypes,
      velox::RowTypePtr inputType)
      : numPartitions_(numPartitions),
        partitionKeyTypes_(std::move(partitionKeyTypes)),
        inputType_(std::move(inputType)) {}

  std::shared_ptr<PartitionType> copartition(
      const PartitionType& other) const override;

  std::shared_ptr<PartitionType> scaleDown(
      int32_t maxPartitions) const override;

  velox::core::PartitionFunctionSpecPtr makeSpec(
      const std::vector<velox::column_index_t>& channels,
      const std::vector<velox::VectorPtr>& constants,
      bool isLocal) const override;

  int32_t numPartitions() const override {
    return numPartitions_;
  }

  const std::vector<velox::TypePtr>& keyTypes() const override {
    return partitionKeyTypes_;
  }

  /// Number of split groups. Test partitioning does not fold buckets, so
  /// groups and partitions coincide.
  int32_t numGroups() const override {
    return numPartitions_;
  }

  std::string toString() const override;

 private:
  const int32_t numPartitions_;
  const std::vector<velox::TypePtr> partitionKeyTypes_;
  const velox::RowTypePtr inputType_;
};

/// PartitionHandle for a single bucket of a bucketed TestTable.
struct TestPartitionHandle : public PartitionHandle {
  explicit TestPartitionHandle(int32_t bucketNumber)
      : bucketNumber(bucketNumber) {}

  const int32_t bucketNumber;
};

/// The Table and Connector objects to which this layout correspond
/// are specified explicitly at init time.
class TestTableLayout : public TableLayout {
 public:
  TestTableLayout(
      const std::string& label,
      Table* table,
      velox::connector::Connector* connector,
      std::vector<const Column*> columns)
      : TableLayout(
            label,
            table,
            connector,
            std::move(columns),
            /*partitionColumns=*/{},
            /*orderColumns=*/{},
            /*sortOrder=*/{},
            /*lookupKeys=*/{},
            /*supportsScan=*/true) {}

  /// Models a table that can only be read by key: 'lookupKeys' are the key
  /// columns and a full scan is refused. Lets a test drive the optimizer's
  /// index-lookup path, which no scannable layout reaches.
  TestTableLayout(
      const std::string& label,
      Table* table,
      velox::connector::Connector* connector,
      std::vector<const Column*> columns,
      std::vector<const Column*> lookupKeys,
      std::vector<const Column*> partitionColumns,
      std::shared_ptr<const PartitionType> partitionType)
      : TableLayout(
            label,
            table,
            connector,
            std::move(columns),
            std::move(partitionColumns),
            /*orderColumns=*/{},
            /*sortOrder=*/{},
            std::move(lookupKeys),
            /*supportsScan=*/false),
        partitionType_(std::move(partitionType)),
        scanPartitionType_(partitionType_) {}

  TestTableLayout(
      const std::string& label,
      Table* table,
      velox::connector::Connector* connector,
      std::vector<const Column*> columns,
      std::vector<const Column*> partitionColumns,
      std::shared_ptr<const PartitionType> partitionType)
      : TableLayout(
            label,
            table,
            connector,
            std::move(columns),
            std::move(partitionColumns),
            /*orderColumns=*/{},
            /*sortOrder=*/{},
            /*lookupKeys=*/{},
            /*supportsScan=*/true),
        partitionType_(std::move(partitionType)),
        scanPartitionType_(partitionType_) {}

  std::shared_ptr<const PartitionType> partitionType() const override {
    return partitionType_;
  }

  folly::coro::Task<std::shared_ptr<const PartitionType>> co_scanPartitionType(
      ConnectorSessionPtr /*session*/,
      velox::connector::ConnectorTableHandlePtr /*tableHandle*/,
      velox::core::ExpressionEvaluator& /*evaluator*/) const override {
    ++numScanPartitionTypeCalls_;
    co_return scanPartitionType_;
  }

  /// Overrides the result of co_scanPartitionType() without changing
  /// partitionType().
  void setScanPartitionType(
      std::shared_ptr<const PartitionType> partitionType) {
    scanPartitionType_ = std::move(partitionType);
  }

  /// Returns how many times co_scanPartitionType() has been called.
  int32_t numScanPartitionTypeCalls() const {
    return numScanPartitionTypeCalls_.load();
  }

  /// Records discrete values to use in 'discretePredicateColumns' and
  /// 'co_discretePredicates' APIs. If called repeatedly, overwrites previous
  /// values.
  void setDiscreteValues(
      const std::vector<std::string>& columnNames,
      const std::vector<velox::Variant>& values);

  std::span<const Column* const> discretePredicateColumns() const override;

  folly::coro::Task<std::unique_ptr<DiscretePredicates>> co_discretePredicates(
      ConnectorSessionPtr session,
      std::vector<const Column*> columns,
      ConnectorReadHandlePtr readHandle,
      std::optional<DiscreteValueExtreme> extreme) const override;

  /// The partitions of a table and of its index table are the values
  /// setDiscreteValues records: the index covers each partition its index
  /// table has. Without partition columns, the index covers the table once
  /// its index table has rows, added or set by setStats.
  folly::coro::Task<void> co_checkVectorIndexCoverage(
      ConnectorSessionPtr session,
      ConnectorReadHandlePtr readHandle,
      velox::core::ExpressionEvaluator& evaluator,
      VectorIndexPtr index) const override;

  velox::connector::ColumnHandlePtr createColumnHandle(
      const ConnectorSessionPtr& session,
      const std::string& columnName,
      std::vector<velox::common::Subfield> subfields,
      std::optional<velox::TypePtr> castToType,
      SubfieldMapping subfieldMapping) const override;

  ConnectorReadHandlePtr createReadHandle(
      const ConnectorSessionPtr& session,
      int32_t tableReferenceId,
      std::vector<velox::connector::ColumnHandlePtr> columnHandles,
      velox::core::ExpressionEvaluator& evaluator,
      std::vector<velox::core::TypedExprPtr> filters,
      std::vector<int32_t>& rejectedFilterIndices,
      velox::RowTypePtr dataColumns,
      std::optional<LookupKeys> lookupKeys) const override;

 private:
  std::vector<const Column*> discreteValueColumns_;
  std::vector<velox::Variant> discreteValues_;
  std::shared_ptr<const PartitionType> partitionType_;
  std::shared_ptr<const PartitionType> scanPartitionType_;
  mutable std::atomic<int32_t> numScanPartitionTypeCalls_{0};
};

/// RowVectors are appended using the addData() interface and the vector
/// of RowVectors are retrieved using the data() interface. Appended
/// data is copied inside an internal memory pool associated with
/// the table. Row count is determined dynamically using a summation
/// of row counts for RowVectors currently stored within the table.
///
/// A table created with `collect_statistics = false` is the exception: it
/// holds its data but reports no row count and no column statistics, modeling
/// a table the metastore has no statistics for. setStats() is then rejected.
class TestTable : public Table {
 public:
  /// Identifies one TestTable instance and one version of its data.
  struct Version {
    /// Identity of this table instance.
    uint64_t tableId;
    /// Counts changes to the table's data.
    uint64_t dataVersion;

    bool operator==(const Version&) const = default;
  };

  /// Name of the stable hidden row identifier stored with each row.
  static constexpr std::string_view kRowId = "$row_id";

  TestTable(
      SchemaTableName name,
      const velox::RowTypePtr& schema,
      const velox::RowTypePtr& hiddenColumns,
      TestConnector* connector,
      const folly::F14FastMap<std::string, velox::Variant>& options,
      std::optional<TestBucketSpec> bucketSpec = std::nullopt,
      folly::F14FastMap<std::string, std::string> columnComments = {},
      std::optional<std::string> comment = std::nullopt,
      std::vector<std::string> primaryKey = {});

  const std::vector<const TableLayout*>& layouts() const override {
    return layouts_;
  }

  /// The table's partition columns (see TestConnectorMetadata::kPartitionedBy).
  const velox::RowTypePtr& partitionColumns() const {
    return partitionColumns_;
  }

  const std::vector<VectorIndexPtr>& vectorIndexes() const override {
    return vectorIndexes_;
  }

  /// Records that the table has 'index', whose storage tables
  /// TestConnectorMetadata created. Tests add an index with
  /// TestConnectorMetadata::co_addVectorIndex, or
  /// TestConnector::addVectorIndex.
  void linkVectorIndex(VectorIndexPtr index) {
    vectorIndexes_.push_back(std::move(index));
  }

  /// Removes the record of the index 'name', which the table has.
  void unlinkVectorIndex(std::string_view name);

  std::optional<uint64_t> numRows() const override {
    if (!collectStatistics_) {
      return std::nullopt;
    }
    return data_.empty() ? numRows_ : dataRows_;
  }

  const std::vector<velox::RowVectorPtr>& data() const {
    return data_;
  }

  /// Type of the RowVectors returned by data().
  const velox::RowTypePtr& dataType() const {
    return dataType_;
  }

  /// Returns the hidden row identifier used by row-level DELETE.
  std::vector<std::string> rowIdColumns(WriteKind kind) const override {
    return kind == WriteKind::kDelete
        ? std::vector<std::string>{std::string{kRowId}}
        : std::vector<std::string>{};
  }

  /// Bucket id of the i-th entry in 'data'. Empty for unbucketed tables.
  const std::vector<int32_t>& dataBucketIds() const {
    return dataBucketIds_;
  }

  const std::optional<TestBucketSpec>& bucketSpec() const {
    return bucketSpec_;
  }

  /// Returns the table's version, or std::nullopt for an unversioned table.
  std::optional<Version> version() const;

  /// Appends a RowVector to the table's data. Each appended vector generates
  /// a separate TestConnectorSplit. Data is copied into the table's internal
  /// memory pool. When 'collectColumnStatistics' is true, computes per-column
  /// statistics incrementally (numDistinct, min/max, nullPct, maxLength,
  /// avgLength, avgSizeInBytes);
  /// `collect_statistics = false` on the table overrides the argument and
  /// collects none. Cannot be combined with setStats on the same table. For
  /// bucketed tables, each non-empty bucket of the input becomes one entry in
  /// 'data'.
  void addData(
      const velox::RowVectorPtr& data,
      bool collectColumnStatistics = true);

  /// Holds a copy of 'data' for the INSERT 'writeId' until commitWrite adds it
  /// to the table (see addData) or abortWrite drops it. The writers of one
  /// INSERT may call this concurrently.
  void stageData(
      int64_t writeId,
      const velox::RowVectorPtr& data,
      bool collectColumnStatistics);

  /// Adds the data staged for the INSERT 'writeId' to the table.
  void commitWrite(int64_t writeId);

  /// Drops the data staged for the INSERT 'writeId'.
  void abortWrite(int64_t writeId);

  /// Removes the rows whose stable identifiers appear in 'rowIds' and returns
  /// how many it removed. An identifier with no live row, such as one an
  /// earlier DELETE removed, removes nothing, so the count can be less than
  /// 'rowIds.size()'. Fails without removing rows if 'expectedVersion' is set
  /// and differs from version().
  int64_t deleteRows(
      const folly::F14FastSet<int64_t>& rowIds,
      std::optional<Version> expectedVersion);

  /// Sets how a row-level DELETE on this table distributes and orders the rows
  /// its writers receive. 'layout' must have a writer: TestConnector deletes
  /// rows only through one.
  void setRowLevelDeleteLayout(DeleteLayout layout) {
    VELOX_CHECK(layout.hasWriter(), "TestTable supports only row-level DELETE");
    rowLevelDeleteLayout_ = std::move(layout);
  }

  /// The layout TestConnectorMetadata::deleteLayout returns for this table.
  const DeleteLayout& rowLevelDeleteLayout() const {
    return rowLevelDeleteLayout_;
  }

  TestTableLayout* mutableLayout() {
    return exportedLayout_.get();
  }

  /// Sets row count and column statistics without adding actual data.
  /// Use this to create tables with controlled statistics for optimizer
  /// testing. Cannot be combined with addData on the same table. Returns this
  /// table.
  TestTable& setStats(
      uint64_t numRows,
      const std::unordered_map<std::string, ColumnStatistics>& columnStats);

  /// Records the values of 'columnNames' the table has, such as its
  /// partitions (see TestTableLayout::setDiscreteValues). Returns this table.
  TestTable& setDiscreteValues(
      const std::vector<std::string>& columnNames,
      const std::vector<velox::Variant>& values) {
    exportedLayout_->setDiscreteValues(columnNames, values);
    return *this;
  }

 private:
  // Per-column state for incremental stat computation during addData.
  struct ColumnTracker {
    // Updates tracker state with values from 'vector'.
    void append(const velox::BaseVector& vector);

    // Builds ColumnStatistics from accumulated state.
    std::unique_ptr<ColumnStatistics> toColumnStatistics(
        uint64_t totalRows,
        const velox::TypePtr& type) const;

    folly::F14FastSet<uint64_t> distinctHashes;
    uint64_t nullCount{0};
    std::optional<velox::Variant> min;
    std::optional<velox::Variant> max;
    int64_t totalLength{0};
    int32_t maxLength{0};
    // In-memory size of all values of a variable-width column.
    int64_t totalSizeInBytes{0};
  };

  struct StagedData {
    velox::RowVectorPtr data;
    bool collectColumnStatistics;
  };

  velox::connector::Connector* connector_;
  std::vector<const TableLayout*> layouts_;
  std::unique_ptr<TestTableLayout> exportedLayout_;
  std::vector<VectorIndexPtr> vectorIndexes_;
  std::shared_ptr<velox::memory::MemoryPool> pool_;
  velox::RowTypePtr dataType_;
  std::vector<velox::RowVectorPtr> data_;
  std::vector<int32_t> dataBucketIds_;
  // Guards 'staged_' against the concurrent writers of an INSERT.
  std::mutex stagedMutex_;
  // Data that INSERTs in progress have written, by write id.
  folly::F14FastMap<int64_t, std::vector<StagedData>> staged_;
  // Guards addData(), deleteRows(), and version().
  mutable std::mutex mutationMutex_;
  // Present for versioned tables; dataVersion advances after a data change.
  std::optional<Version> version_;
  // Assigns each appended row an identifier that survives later deletions.
  int64_t nextRowId_{0};
  // Row-level DELETE layout; the default asks for no shuffle and no sort.
  DeleteLayout rowLevelDeleteLayout_{
      DeleteLayout::rowLevel({}, {}, nullptr, {}, {})};
  uint64_t numRows_{0};
  uint64_t dataRows_{0};
  bool collectStatistics_{true};
  // True once column statistics have been collected; deletes recompute them.
  bool hasColumnStatistics_{false};
  std::vector<ColumnTracker> columnTrackers_;

  std::optional<TestBucketSpec> bucketSpec_;
  // The table's partition columns (see TestConnectorMetadata::kPartitionedBy).
  velox::RowTypePtr partitionColumns_;
  std::unique_ptr<velox::core::PartitionFunction> partitionFunction_;
};

/// SplitSource for TestTable. Emits one TestConnectorSplit per index in
/// 'dataIndices'. When 'partitionType' is set, tags each Split with
/// remotePartition = dataBucketIds[i] % partitionType->numPartitions() and
/// groupId = dataBucketIds[i].
class TestSplitSource : public SplitSource {
 public:
  TestSplitSource(
      const std::string& connectorId,
      std::vector<size_t> dataIndices,
      std::vector<int32_t> dataBucketIds = {},
      std::shared_ptr<PartitionType> partitionType = nullptr)
      : connectorId_(connectorId),
        dataIndices_(std::move(dataIndices)),
        dataBucketIds_(std::move(dataBucketIds)),
        partitionType_(std::move(partitionType)) {}

  folly::coro::Task<SplitBatch> co_getSplits(uint32_t maxSplitCount) override;

 private:
  const std::string connectorId_;
  const std::vector<size_t> dataIndices_;
  const std::vector<int32_t> dataBucketIds_;
  const std::shared_ptr<PartitionType> partitionType_;
  size_t nextOffset_{0};
};

class TestConnectorMetadata;

/// Unbucketed: one PartitionHandle covering the whole table.
/// Bucketed: one TestPartitionHandle per bucket; getSplitSource emits splits
/// only for the requested buckets' entries.
class TestSplitManager : public ConnectorSplitManager {
 public:
  /// `metadata` must outlive this split manager.
  explicit TestSplitManager(TestConnectorMetadata& metadata)
      : metadata_{metadata} {}

  folly::coro::Task<std::vector<PartitionHandlePtr>> co_listPartitions(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      velox::core::ExpressionEvaluator& evaluator) override;

  std::shared_ptr<SplitSource> getSplitSource(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      const std::vector<PartitionHandlePtr>& partitions,
      const std::shared_ptr<PartitionType>& partitionType,
      std::optional<double> samplePercentage) override;

 private:
  // Metadata that resolves the tables this split manager enumerates.
  TestConnectorMetadata& metadata_;
};

class TestColumnHandle : public velox::connector::ColumnHandle {
 public:
  TestColumnHandle(const std::string& name, const velox::TypePtr& type)
      : name_(name), type_(type) {}

  const std::string& name() const override {
    return name_;
  }

  const velox::TypePtr& type() const {
    return type_;
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = TestColumnHandle::getClassName();
    obj["columnName"] = name_;
    obj["columnType"] = type_->serialize();
    return obj;
  }

  static std::shared_ptr<TestColumnHandle> create(const folly::dynamic& obj) {
    auto name = obj["columnName"].asString();
    auto type = velox::Type::create(obj["columnType"]);
    return std::make_shared<TestColumnHandle>(name, type);
  }

  static void registerSerDe() {
    velox::registerDeserializer<TestColumnHandle>();
  }

  VELOX_DEFINE_CLASS_NAME(TestColumnHandle)

 private:
  const std::string name_;
  const velox::TypePtr type_;
};

/// Connector split containing an index into the data_ vector of the table.
/// Each split yields the RowVector at the corresponding index in the table
/// data.
class TestConnectorSplit : public velox::connector::ConnectorSplit {
 public:
  TestConnectorSplit(const std::string& connectorId, size_t index)
      : ConnectorSplit(connectorId), index_(index) {}

  size_t index() const {
    return index_;
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = TestConnectorSplit::getClassName();
    obj["connectorId"] = connectorId;
    obj["index"] = index_;
    return obj;
  }

  static std::shared_ptr<TestConnectorSplit> create(const folly::dynamic& obj) {
    auto connectorId = obj["connectorId"].asString();
    auto index = obj["index"].asInt();
    return std::make_shared<TestConnectorSplit>(connectorId, index);
  }

  static void registerSerDe() {
    velox::registerDeserializer<TestConnectorSplit>();
  }

  VELOX_DEFINE_CLASS_NAME(TestConnectorSplit)

 private:
  const size_t index_;
};

/// The layout corresponding to the handle is provided at
/// initialization time.
class TestTableHandle : public velox::connector::ConnectorTableHandle {
 public:
  TestTableHandle(
      const std::string& connectorId,
      int32_t tableReferenceId,
      const SchemaTableName& name,
      int64_t size,
      std::vector<velox::connector::ColumnHandlePtr> columnHandles)
      : ConnectorTableHandle(connectorId),
        tableReferenceId_(tableReferenceId),
        name_(name),
        size_(size),
        columnHandles_(std::move(columnHandles)),
        nameString_(name.toString()) {}

  TestTableHandle(
      const TableLayout& layout,
      int32_t tableReferenceId,
      std::vector<velox::connector::ColumnHandlePtr> columnHandles,
      bool lookup = false)
      : TestTableHandle(
            layout.connector()->connectorId(),
            tableReferenceId,
            layout.table().name(),
            getTableSize(layout),
            std::move(columnHandles)) {
    lookup_ = lookup;
  }

  bool supportsIndexLookup() const override {
    return lookup_;
  }

  static int64_t getTableSize(const TableLayout& layout) {
    auto& table = dynamic_cast<const TestTable&>(layout.table());
    return table.data().size();
  }

  /// Returns the table reference ID the handle was created for.
  int32_t tableReferenceId() const {
    return tableReferenceId_;
  }

  const SchemaTableName& schemaTableName() const {
    return name_;
  }

  const std::string& name() const override {
    return nameString_;
  }

  int64_t size() const {
    return size_;
  }

  std::string toString() const override {
    return name();
  }

  const std::vector<velox::connector::ColumnHandlePtr>& columnHandles() const {
    return columnHandles_;
  }

  // True when the handle was built for an index lookup rather than a scan.
  bool lookup_{false};

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = TestTableHandle::getClassName();
    obj["connectorId"] = connectorId();
    obj["tableReferenceId"] = tableReferenceId_;
    obj["schemaName"] = name_.schema;
    obj["tableName"] = name_.table;
    obj["size"] = size_;
    folly::dynamic columns = folly::dynamic::array;
    for (const auto& handle : columnHandles_) {
      columns.push_back(handle->serialize());
    }
    obj["columnHandles"] = std::move(columns);
    return obj;
  }

  static velox::connector::ConnectorTableHandlePtr create(
      const folly::dynamic& obj,
      void* /*context*/) {
    auto connectorId = obj["connectorId"].asString();
    auto schema = obj["schemaName"].asString();
    auto tableName = obj["tableName"].asString();
    auto size = obj["size"].asInt();
    std::vector<velox::connector::ColumnHandlePtr> columnHandles;
    if (obj.count("columnHandles")) {
      for (const auto& col : obj["columnHandles"]) {
        columnHandles.push_back(
            velox::ISerializable::deserialize<velox::connector::ColumnHandle>(
                col));
      }
    }
    return std::make_shared<TestTableHandle>(
        connectorId,
        static_cast<int32_t>(obj["tableReferenceId"].asInt()),
        SchemaTableName(schema, tableName),
        size,
        std::move(columnHandles));
  }

  static void registerSerDe() {
    velox::registerDeserializerWithContext<TestTableHandle>();
  }

  VELOX_DEFINE_CLASS_NAME(TestTableHandle)

 private:
  const int32_t tableReferenceId_;
  const SchemaTableName name_;
  const int64_t size_;
  const std::vector<velox::connector::ColumnHandlePtr> columnHandles_;
  const std::string nameString_;
};

/// The TestInsertTableHandle should be populated using the table
/// name as the name parameter so that lookups can be performed
/// against the ConnectorMetadata table map.
class TestInsertTableHandle
    : public velox::connector::ConnectorInsertTableHandle {
 public:
  TestInsertTableHandle(
      SchemaTableName tableName,
      WriteKind kind,
      int64_t writeId)
      : tableName_(std::move(tableName)), kind_{kind}, writeId_{writeId} {}

  const SchemaTableName& tableName() const {
    return tableName_;
  }

  /// Tells abortWrite whether the write created the table.
  WriteKind kind() const {
    return kind_;
  }

  /// Identifies the write's staged data in the table (see
  /// TestTable::stageData).
  int64_t writeId() const {
    return writeId_;
  }

  std::string toString() const override {
    return tableName_.toString();
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = TestInsertTableHandle::getClassName();
    obj["schemaName"] = tableName_.schema;
    obj["tableName"] = tableName_.table;
    obj["kind"] = WriteKindName::toName(kind_);
    obj["writeId"] = writeId_;
    return obj;
  }

  static std::shared_ptr<TestInsertTableHandle> create(
      const folly::dynamic& obj) {
    return std::make_shared<TestInsertTableHandle>(
        SchemaTableName(
            obj["schemaName"].asString(), obj["tableName"].asString()),
        WriteKindName::toWriteKind(obj["kind"].asString()),
        obj["writeId"].asInt());
  }

  static void registerSerDe() {
    velox::registerDeserializer<TestInsertTableHandle>();
  }

  VELOX_DEFINE_CLASS_NAME(TestInsertTableHandle)

 private:
  const SchemaTableName tableName_;
  const WriteKind kind_;
  const int64_t writeId_;
};

/// Identifies the TestConnector table whose row deletions a writer stages.
class TestDeleteTableHandle
    : public velox::connector::ConnectorInsertTableHandle {
 public:
  explicit TestDeleteTableHandle(SchemaTableName tableName)
      : tableName_(std::move(tableName)) {}

  const SchemaTableName& tableName() const {
    return tableName_;
  }

  std::string toString() const override {
    return tableName_.toString();
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = TestDeleteTableHandle::getClassName();
    obj["schemaName"] = tableName_.schema;
    obj["tableName"] = tableName_.table;
    return obj;
  }

  static std::shared_ptr<TestDeleteTableHandle> create(
      const folly::dynamic& obj) {
    return std::make_shared<TestDeleteTableHandle>(SchemaTableName(
        obj["schemaName"].asString(), obj["tableName"].asString()));
  }

  static void registerSerDe() {
    velox::registerDeserializer<TestDeleteTableHandle>();
  }

  VELOX_DEFINE_CLASS_NAME(TestDeleteTableHandle)

 private:
  const SchemaTableName tableName_;
};

/// Provides a metadata-owned session property for TestConnector.
class TestMetadataConfigProvider : public velox::config::ConfigProvider {
 public:
  static constexpr std::string_view kMetadataProperty = "metadata_property";

  std::vector<velox::config::ConfigProperty> properties() const override {
    return {{
        std::string{kMetadataProperty},
        velox::config::ConfigPropertyType::kString,
        "default",
        "Test-only metadata property.",
    }};
  }

  std::string normalize(std::string_view name, std::string_view value)
      const override {
    VELOX_CHECK_EQ(name, kMetadataProperty);
    return "metadata:" + std::string{value};
  }
};

/// Contains an in-memory map of TestTables inserted via the addTable
/// API. Tables are retrieved by name using the findTable API. The
/// splitManager API returns a TestSplitManager. createColumnHandle
/// returns a TestColumnHandle for the specified layout and column.
/// createReadHandle returns a ConnectorReadHandle wrapping a TestTableHandle
/// for the specified layout. Filter pushdown is not supported.
class TestConnectorMetadata : public ConnectorMetadata {
 public:
  static constexpr std::string_view kDefaultSchema = "default";

  /// CREATE TABLE property to mark columns as hidden.
  /// Example: WITH (hidden = ARRAY['col1', 'col2']).
  static constexpr std::string_view kHidden = "hidden";

  /// CREATE TABLE property to mark columns for EXPLAIN IO output.
  /// Example: WITH (explain_io = ARRAY['ds']).
  static constexpr std::string_view kExplainIo = "explain_io";

  /// CREATE TABLE property naming the key columns of a lookup-only table,
  /// which cannot be scanned. Example: WITH (lookup_keys = ARRAY['id']).
  static constexpr std::string_view kLookupKeys = "lookup_keys";

  /// CREATE TABLE property. When false, the table reports no row count and no
  /// column statistics regardless of the data it holds, modeling a table the
  /// metastore has no statistics for. Defaults to true.
  /// Example: WITH (collect_statistics = false).
  static constexpr std::string_view kCollectStatistics = "collect_statistics";

  /// CREATE TABLE property naming the table's partition columns, by which its
  /// vector indexes are partitioned. A test table holds no partitions of data:
  /// setDiscreteValues records the partitions it has.
  /// Example: WITH (partitioned_by = ARRAY['ds']).
  static constexpr std::string_view kPartitionedBy = "partitioned_by";

  /// CREATE TABLE property that enables version tracking for this table.
  /// Defaults to false.
  /// Example: WITH (versioned = true).
  static constexpr std::string_view kVersioned = "versioned";

  explicit TestConnectorMetadata(TestConnector* connector)
      : connector_(connector),
        splitManager_(std::make_unique<TestSplitManager>(*this)) {}

  const velox::config::ConfigProvider* configProvider() const override {
    static const TestMetadataConfigProvider kProvider;
    return &kProvider;
  }

  /// Creates version-observation state when this session enables
  /// TestConfigProvider::kValidateTableVersions; returns nullptr otherwise.
  std::unique_ptr<ConnectorQueryState> makeQueryState(
      const ConnectorSession& session) const override;

  /// Signature of a matcher that, for a given plan subtree, returns
  /// the pushdown roots this connector wants to absorb.
  using PushdownMatcher =
      std::function<std::vector<PushdownRoot>(const optimizer::Node&)>;
  using AsyncPushdownMatcher = std::function<folly::coro::Task<
      std::vector<PushdownRoot>>(ConnectorSessionPtr, const optimizer::Node&)>;

  /// Installs a synchronous pushdown matcher. Passing nullptr clears it.
  void setPushdownMatcher(PushdownMatcher matcher);

  /// Installs a matcher that may suspend while producing pushdown roots.
  void setAsyncPushdownMatcher(AsyncPushdownMatcher matcher);

  bool isPushdownSupported() const override;

  folly::coro::Task<std::vector<PushdownRoot>> co_pushdown(
      ConnectorSessionPtr session,
      const optimizer::Node& offeredSubtree) const override;

  TablePtr findTable(const SchemaTableName& tableName) override;

  /// Non-interface method which supplies a non-const Table reference
  /// which is capable of performing writes to the underlying table.
  std::shared_ptr<TestTable> findTableInternal(
      const SchemaTableName& tableName);

  ConnectorSplitManager* splitManager() override {
    return splitManager_.get();
  }

  /// Registers a TestTable in the connector metadata. Throws if the name is
  /// already taken. When 'bucketSpec' is set, appended rows are hash-bucketed.
  /// @param columnComments Descriptions for the named columns, as a catalog
  /// records them. A column the map does not name has none.
  std::shared_ptr<TestTable> addTable(
      SchemaTableName tableName,
      const velox::RowTypePtr& schema,
      const velox::RowTypePtr& hiddenColumns,
      std::optional<TestBucketSpec> bucketSpec = std::nullopt,
      folly::F14FastMap<std::string, std::string> columnComments = {});

  /// Registers a table that can only be read by key: 'lookupKeyNames' are its
  /// key columns and a full scan is refused.
  std::shared_ptr<TestTable> addLookupTable(
      const std::string& name,
      const velox::RowTypePtr& schema,
      const std::vector<std::string>& lookupKeyNames,
      std::optional<TestBucketSpec> bucketSpec = std::nullopt);

  /// Appends data to the table with the specified name.
  void appendData(
      const SchemaTableName& tableName,
      const velox::RowVectorPtr& data);

  void setDiscreteValues(
      const SchemaTableName& tableName,
      const std::vector<std::string>& columnNames,
      const std::vector<velox::Variant>& values);

  /// See TestTable::setStats.
  void setStats(
      const SchemaTableName& tableName,
      uint64_t numRows,
      const std::unordered_map<std::string, ColumnStatistics>& columnStats);

  ConnectorWriteHandlePtr beginWrite(
      const ConnectorSessionPtr& session,
      const TablePtr& table,
      WriteKind kind,
      bool explain) override;

  /// Returns the target table's row-level DELETE layout (see
  /// TestTable::setRowLevelDeleteLayout).
  DeleteLayout deleteLayout(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      bool exact) override;

  /// Returns a handle whose writers stage the identifiers of the rows to
  /// delete.
  ConnectorDeleteHandlePtr beginDelete(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      const DeleteLayout& layout,
      bool explain) override;

  /// Adds the rows the writers staged to the table and returns their number.
  RowsFuture finishWrite(
      const ConnectorSessionPtr& session,
      const ConnectorWriteHandlePtr& handle,
      const std::vector<velox::RowVectorPtr>& writeResults,
      velox::RowVectorPtr groupingKeys,
      std::vector<std::vector<ColumnStatistics>> groupStats) override;

  /// Drops the rows the writers staged, and the table an aborted CREATE TABLE
  /// created.
  velox::ContinueFuture abortWrite(
      const ConnectorSessionPtr& session,
      const ConnectorWriteHandlePtr& handle) noexcept override;

  /// Removes the rows the writers staged, passes each writer's identifiers to
  /// TestConnector::onFinishDelete, and returns the number of rows removed.
  RowsFuture finishDelete(
      const ConnectorSessionPtr& session,
      const ConnectorDeleteHandlePtr& handle,
      const std::vector<velox::RowVectorPtr>& deleteResults) override;

  /// Invokes TestConnector::onAbortDelete. The table is unchanged: rows are
  /// removed only in finishDelete.
  velox::ContinueFuture abortDelete(
      const ConnectorSessionPtr& session,
      const ConnectorDeleteHandlePtr& handle) noexcept override;

  bool dropTable(
      const ConnectorSessionPtr& session,
      const SchemaTableName& tableName,
      bool ifExists,
      bool explain) override;

  /// Shortcut for dropTable(session, tableName, true, false).
  bool dropTableIfExists(const SchemaTableName& tableName) {
    return dropTable(nullptr, tableName, true, /*explain=*/false);
  }

  velox::TypePtr findType(const SchemaTypeName& typeName) override;

  /// Registers a user-defined type for findType() resolution. Throws if a type
  /// with the same name is already registered.
  void addType(const SchemaTypeName& typeName, velox::TypePtr type);

  std::vector<SqlFunctionDefinitionPtr> findFunction(
      const SchemaFunctionName& functionName) override;

  /// Registers a SQL-invoked function overload for findFunction() resolution.
  /// Multiple overloads may be registered under the same name; they are
  /// returned together and selected by argument type.
  void addFunction(
      const SchemaFunctionName& functionName,
      SqlFunctionDefinition definition);

  ProcedurePtr findProcedure(const SchemaProcedureName& name) override;

  /// Registers a stored procedure for findProcedure() resolution. Throws if a
  /// procedure with the same name is already registered.
  void addProcedure(const SchemaProcedureName& name, Procedure procedure);

  ViewPtr findView(const SchemaTableName& tableName) override;

  /// Register a view with the given name, output schema, and SQL text.
  void createView(
      const SchemaTableName& viewName,
      velox::RowTypePtr type,
      std::string_view text);

  /// Remove a view by name. Returns true if the view existed.
  bool dropView(const SchemaTableName& viewName);

  std::vector<std::string> listSchemaNames(
      const ConnectorSessionPtr& session) override;

  bool schemaExists(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) override;

  std::vector<std::string> listTableNames(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) override;

  void createSchema(
      const ConnectorSessionPtr& session,
      const std::string& schemaName,
      bool ifNotExists,
      const folly::F14FastMap<std::string, velox::Variant>& properties)
      override;

  void dropSchema(
      const ConnectorSessionPtr& session,
      const std::string& schemaName,
      bool ifExists) override;

  std::optional<TableDefinitionSupport> supportsCreateTable() const override {
    return TableDefinitionSupport{
        .columnComments = true,
        .tableComment = true,
        .primaryKey = true,
        .vectorIndexes = true,
    };
  }

 protected:
  folly::coro::Task<std::optional<bool>> co_doAddColumn(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      ColumnDefinition column,
      bool ifTableExists,
      bool ifNotExists,
      bool explain) override;

  folly::coro::Task<TablePtr> co_doCreateTable(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      TableDefinition definition,
      std::vector<ResolvedVectorIndex> vectorIndexes,
      bool ifNotExists,
      bool explain) override;

  /// Partitions the index as its table (see kPartitionedBy). Its properties
  /// may include only the index's own.
  folly::coro::Task<bool> co_doAddVectorIndex(
      ConnectorSessionPtr session,
      TablePtr table,
      ResolvedVectorIndex index,
      bool ifNotExists,
      bool explain) override;

  bool doDropVectorIndex(
      const ConnectorSessionPtr& session,
      const TablePtr& table,
      std::string_view name,
      bool ifExists,
      bool explain) override;

 private:
  // Creates the index 'index' of 'table', partitioned as the table, with its
  // codec table and index table, named after the table and the index, e.g.
  // products__i__codecs.
  void createVectorIndex(TestTable& table, ResolvedVectorIndex index);

  // Registers 'table' under its name. Throws if the name is already taken.
  std::shared_ptr<TestTable> registerTable(std::shared_ptr<TestTable> table);

  // Throws a user error if a table has the name of a storage table of the
  // index 'name' of 'tableName'.
  void checkStorageTablesFree(
      const SchemaTableName& tableName,
      std::string_view name) const;

  TestConnector* connector_;
  folly::F14FastMap<SchemaTableName, std::shared_ptr<TestTable>> tables_;
  // Identifies each write beginWrite starts (see TestInsertTableHandle).
  std::atomic<int64_t> nextWriteId_{0};
  // The centroids tables findTable made, by name (see
  // VectorIndex::centroidsTableName()). Each is made once: a table's memory
  // pool takes the table's name.
  folly::F14FastMap<SchemaTableName, std::shared_ptr<TestTable>>
      centroidsTables_;
  std::unique_ptr<TestSplitManager> splitManager_;
  AsyncPushdownMatcher asyncPushdownMatcher_;

  struct ViewDefinition {
    velox::RowTypePtr type;
    std::string text;
  };
  folly::F14FastMap<SchemaTableName, ViewDefinition> views_;

  folly::F14FastSet<std::string> schemas_{"default"};
  folly::F14FastMap<SchemaTypeName, velox::TypePtr> types_;
  folly::F14FastMap<SchemaFunctionName, std::vector<SqlFunctionDefinitionPtr>>
      functions_;
  folly::F14FastMap<SchemaProcedureName, ProcedurePtr> procedures_;
};

/// At DataSource creation time, the data contained in the corresponding Table
/// object is retrieved and cached. On each call to next(), one RowVectorPtr
/// returned to the caller, followed by nullptr once data is exhausted.
/// Runtime stats are not populated for the data source.
class TestDataSource : public velox::connector::DataSource {
 public:
  TestDataSource(
      const velox::RowTypePtr& outputType,
      const velox::connector::ColumnHandleMap& handles,
      TablePtr table,
      velox::memory::MemoryPool* pool);

  void addSplit(
      std::shared_ptr<velox::connector::ConnectorSplit> split) override;

  std::optional<velox::RowVectorPtr> next(
      uint64_t size,
      velox::ContinueFuture& future) override;

  void addDynamicFilter(
      velox::column_index_t outputChannel,
      const std::shared_ptr<velox::common::Filter>& filter) override;

  uint64_t getCompletedBytes() override {
    return completedBytes_;
  }

  uint64_t getCompletedRows() override {
    return completedRows_;
  }

  std::unordered_map<std::string, velox::RuntimeMetric> getRuntimeStats()
      override {
    return {};
  }

 private:
  const velox::RowTypePtr outputType_;
  velox::memory::MemoryPool* pool_;
  std::shared_ptr<TestConnectorSplit> split_;
  std::vector<velox::RowVectorPtr> data_;
  std::vector<velox::column_index_t> outputMappings_;
  uint64_t completedBytes_{0};
  uint64_t completedRows_{0};
  bool more_{false};
};

/// ConfigProvider for TestConnector session properties.
class TestConfigProvider : public velox::config::ConfigProvider {
 public:
  /// Enables per-query table version validation. Defaults to false.
  static constexpr const char* kValidateTableVersions =
      "validate_table_versions";

  static constexpr const char* kCollectColumnStatistics =
      "collect_column_statistics";

  /// When non-empty, TestSplitManager::co_listPartitions throws a user
  /// error with this value as the message. Used by tests that need to
  /// verify a session property reaches connector split-generation.
  static constexpr const char* kListPartitionsError = "list_partitions_error";

  /// When non-empty, TestConnectorMetadata::finishWrite throws a user error
  /// with this value as the message. Used by tests that verify a write reaches
  /// connector commit.
  static constexpr const char* kFinishWriteError = "finish_write_error";

  /// Seed for the TABLESAMPLE SYSTEM split coin flip. Defaults to a fixed
  /// value so sampled split sets are reproducible across test runs.
  static constexpr const char* kSampleSeed = "sample_seed";

  std::vector<velox::config::ConfigProperty> properties() const override {
    return {
        {kValidateTableVersions,
         velox::config::ConfigPropertyType::kBoolean,
         "false",
         "Validate table versions captured while planning this query."},
        {kCollectColumnStatistics,
         velox::config::ConfigPropertyType::kBoolean,
         "true",
         "Collect per-column statistics when writing data to a table."},
        {kListPartitionsError,
         velox::config::ConfigPropertyType::kString,
         "",
         "Test-only: if non-empty, co_listPartitions throws this message."},
        {kFinishWriteError,
         velox::config::ConfigPropertyType::kString,
         "",
         "Test-only: if non-empty, finishWrite throws this message."},
        {kSampleSeed,
         velox::config::ConfigPropertyType::kString,
         "42",
         "Test-only: seed for TABLESAMPLE SYSTEM split sampling."},
    };
  }

  std::string normalize(std::string_view /*name*/, std::string_view value)
      const override {
    return std::string(value);
  }
};

/// Contains an embedded TestConnectorMetadata to which TestTables are
/// added at runtime using the addTable API. Data is appended to a
/// TestTable via the appendData method. createDataSource creates a
/// TestDataSource object which returns appended data. createDataSink
/// creates a TestDataSink object which appends additional data to
/// the associated table, or a TestDeleteDataSink for a row-level DELETE.
///
/// Tables can track versions. See "Versioned Tables" in README.md for the
/// version model and the `validate_table_versions` session property.
class TestConnector : public velox::connector::Connector {
 public:
  static constexpr std::string_view kDefaultSchema =
      TestConnectorMetadata::kDefaultSchema;

  explicit TestConnector(
      const std::string& id,
      std::shared_ptr<const velox::config::ConfigBase> config = nullptr,
      std::shared_ptr<velox::memory::MemoryPool> rootPool = nullptr)
      : Connector(id, std::move(config)),
        rootPool_{std::move(rootPool)},
        metadata_{std::make_shared<TestConnectorMetadata>(this)} {
    registerSerDe();
  }

  /// Returns the metadata instance owned by this connector. Callers are
  /// responsible for inserting it into a ConnectorMetadataRegistry.
  const std::shared_ptr<TestConnectorMetadata>& metadata() const {
    return metadata_;
  }

  /// Returns the parent pool to use for TestTable allocations, or nullptr
  /// to fall back to the global singleton MemoryManager. Set via the
  /// constructor's 'rootPool' parameter; suite-scoped fixtures pass a pool
  /// from a standalone MemoryManager so the table data is not bound to
  /// the singleton (which OperatorTestBase resets per test).
  velox::memory::MemoryPool* tableRootPool() const {
    return rootPool_.get();
  }

  const velox::config::ConfigProvider* configProvider() const override {
    static const TestConfigProvider kProvider;
    return &kProvider;
  }

  bool supportsSplitPreload() const override {
    return true;
  }

  bool canAddDynamicFilter() const override {
    return false;
  }

  std::unique_ptr<velox::connector::DataSource> createDataSource(
      const velox::RowTypePtr& outputType,
      const velox::connector::ConnectorTableHandlePtr& tableHandle,
      const velox::connector::ColumnHandleMap& columnHandles,
      velox::connector::ConnectorQueryCtx* connectorQueryCtx) override;

  std::unique_ptr<velox::connector::DataSink> createDataSink(
      velox::RowTypePtr inputType,
      velox::connector::ConnectorInsertTableHandlePtr
          connectorInsertTableHandle,
      velox::connector::ConnectorQueryCtx* connectorQueryCtx,
      velox::connector::CommitStrategy commitStrategy) override;

  /// Registers a TestTable. Throws if the name is already taken. When
  /// 'bucketSpec' is set, the table is hash-bucketed.
  std::shared_ptr<TestTable> addTable(
      SchemaTableName tableName,
      const velox::RowTypePtr& schema,
      const velox::RowTypePtr& hiddenColumns = velox::ROW({}),
      std::optional<TestBucketSpec> bucketSpec = std::nullopt,
      folly::F14FastMap<std::string, std::string> columnComments = {});

  /// Convenience overload that uses kDefaultSchema as the schema.
  std::shared_ptr<TestTable> addTable(
      const std::string& name,
      const velox::RowTypePtr& schema,
      const velox::RowTypePtr& hiddenColumns = velox::ROW({}),
      std::optional<TestBucketSpec> bucketSpec = std::nullopt,
      folly::F14FastMap<std::string, std::string> columnComments = {}) {
    return addTable(
        {std::string(kDefaultSchema), name},
        schema,
        hiddenColumns,
        std::move(bucketSpec),
        std::move(columnComments));
  }

  /// Registers a TestTable in the default schema with connector table options.
  std::shared_ptr<TestTable> addTable(
      const std::string& name,
      const velox::RowTypePtr& schema,
      const folly::F14FastMap<std::string, velox::Variant>& options);

  /// Registers a TestTable in the default schema as CREATE TABLE 'definition'
  /// does.
  std::shared_ptr<TestTable> addTable(
      const std::string& name,
      TableDefinition definition);

  /// Adds the table 'name' of kDefaultSchema, partitioned by
  /// 'partitionColumns' (see TestConnectorMetadata::kPartitionedBy).
  std::shared_ptr<TestTable> addPartitionedTable(
      const std::string& name,
      const velox::RowTypePtr& schema,
      const std::vector<std::string>& partitionColumns);

  /// Adds the index 'definition' declares to the table 'tableName' of
  /// kDefaultSchema, as ADD VECTOR INDEX does (see
  /// ConnectorMetadata::co_addVectorIndex), and returns it.
  VectorIndexPtr addVectorIndex(
      const std::string& tableName,
      VectorIndexDefinition definition);

  /// Returns the table 'tableName', or nullptr if there is none.
  std::shared_ptr<TestTable> findTable(const SchemaTableName& tableName);

  /// Registers a lookup-only table in the default schema.
  std::shared_ptr<TestTable> addLookupTable(
      const std::string& name,
      const velox::RowTypePtr& schema,
      const std::vector<std::string>& lookupKeyNames,
      std::optional<TestBucketSpec> bucketSpec = std::nullopt) {
    return metadata_->addLookupTable(
        name, schema, lookupKeyNames, std::move(bucketSpec));
  }

  /// Appends data to the table with the specified name.
  void appendData(
      const SchemaTableName& tableName,
      const velox::RowVectorPtr& data);

  /// Convenience overload that uses kDefaultSchema as the schema.
  void appendData(std::string_view name, const velox::RowVectorPtr& data) {
    appendData({std::string(kDefaultSchema), std::string(name)}, data);
  }

  void setDiscreteValues(
      const SchemaTableName& tableName,
      const std::vector<std::string>& columnNames,
      const std::vector<velox::Variant>& values);

  /// Convenience overload that uses kDefaultSchema as the schema.
  void setDiscreteValues(
      const std::string& name,
      const std::vector<std::string>& columnNames,
      const std::vector<velox::Variant>& values) {
    setDiscreteValues({std::string(kDefaultSchema), name}, columnNames, values);
  }

  /// Sets statistics for the table with the specified name.
  void setStats(
      const SchemaTableName& tableName,
      uint64_t numRows,
      const std::unordered_map<std::string, ColumnStatistics>& columnStats);

  /// Convenience overload that uses kDefaultSchema as the schema.
  void setStats(
      const std::string& tableName,
      uint64_t numRows,
      const std::unordered_map<std::string, ColumnStatistics>& columnStats) {
    setStats({std::string(kDefaultSchema), tableName}, numRows, columnStats);
  }

  bool dropTableIfExists(const SchemaTableName& name);

  bool dropTableIfExists(std::string_view tableName) {
    return dropTableIfExists(
        {std::string(kDefaultSchema), std::string(tableName)});
  }

  void dropTablesIfExists(std::initializer_list<std::string_view> tableNames) {
    for (auto tableName : tableNames) {
      dropTableIfExists(tableName);
    }
  }

  static void registerSerDe();

  void addTpchTables();

  /// Registers the TPC-H tables with column statistics for the given scale
  /// factor, without generating any data, so the optimizer can plan TPC-H
  /// queries at any scale instantly. Row counts, distinct counts, and value
  /// ranges all follow the TPC-H spec.
  void addTpchTables(double scaleFactor);

  /// Callback receiving the filter expressions the optimizer pushes into a
  /// scan. Installed by tests to inspect the exact form a connector is handed.
  using FilterInspector =
      std::function<void(const std::vector<velox::core::TypedExprPtr>&)>;

  /// Installs a callback invoked with the 'filters' argument of every
  /// TestTableLayout::createReadHandle call.
  void setOnCreateReadHandle(FilterInspector inspector) {
    onCreateReadHandle_ = std::move(inspector);
  }

  // Returns the installed inspector, or an empty std::function if none was set.
  const FilterInspector& onCreateReadHandle() const {
    return onCreateReadHandle_;
  }

  /// Callback receiving the columns and extreme hint the optimizer passes to a
  /// listing. Installed by tests to inspect what the connector is asked for.
  using DiscretePredicatesInspector = std::function<void(
      const std::vector<const Column*>& columns,
      std::optional<DiscreteValueExtreme> extreme)>;

  /// Installs a callback invoked with the 'columns' and 'extreme' arguments of
  /// every TestTableLayout::co_discretePredicates call.
  void setOnDiscretePredicates(DiscretePredicatesInspector inspector) {
    onDiscretePredicates_ = std::move(inspector);
  }

  /// Returns the installed inspector, or an empty std::function if none was
  /// set.
  const DiscretePredicatesInspector& onDiscretePredicates() const {
    return onDiscretePredicates_;
  }

  /// Callback receiving the row identifiers each writer of a finished DELETE
  /// staged, one list per writer that staged rows, in its staging order.
  using DeleteInspector =
      std::function<void(const std::vector<std::vector<int64_t>>&)>;

  /// Installs a callback invoked once per row-level DELETE that runs its
  /// writers, before its rows are removed.
  void setOnFinishDelete(DeleteInspector inspector) {
    onFinishDelete_ = std::move(inspector);
  }

  /// Returns the installed inspector, or an empty std::function if none was
  /// set.
  const DeleteInspector& onFinishDelete() const {
    return onFinishDelete_;
  }

  /// Callback receiving the session of a connector call.
  using SessionInspector = std::function<void(const ConnectorSession&)>;

  /// Installs a callback invoked with the session of every
  /// TestSplitManager::co_listPartitions call.
  void setOnListPartitions(SessionInspector inspector) {
    onListPartitions_ = std::move(inspector);
  }

  /// Returns the installed inspector, or an empty std::function if none was
  /// set.
  const SessionInspector& onListPartitions() const {
    return onListPartitions_;
  }

  /// Installs a callback invoked on every beginWrite call. A callback that
  /// throws fails the write before it begins.
  void setOnBeginWrite(std::function<void()> callback) {
    onBeginWrite_ = std::move(callback);
  }

  /// Returns the installed callback, or an empty std::function if none was
  /// set.
  const std::function<void()>& onBeginWrite() const {
    return onBeginWrite_;
  }

  /// Installs a callback invoked on every beginDelete call. A callback that
  /// throws fails the delete before it begins.
  void setOnBeginDelete(std::function<void()> callback) {
    onBeginDelete_ = std::move(callback);
  }

  /// Returns the installed callback, or an empty std::function if none was
  /// set.
  const std::function<void()>& onBeginDelete() const {
    return onBeginDelete_;
  }

  /// Installs a callback invoked once per aborted row-level DELETE.
  void setOnAbortDelete(std::function<void()> callback) {
    onAbortDelete_ = std::move(callback);
  }

  /// Returns the installed callback, or an empty std::function if none was
  /// set.
  const std::function<void()>& onAbortDelete() const {
    return onAbortDelete_;
  }

  /// Register a view with the given name, output schema, and SQL text.
  void createView(
      const SchemaTableName& viewName,
      velox::RowTypePtr type,
      std::string_view text);

  /// Remove a view by name. Returns true if the view existed.
  bool dropView(const SchemaTableName& viewName);

 private:
  const std::shared_ptr<velox::memory::MemoryPool> rootPool_;
  const std::shared_ptr<TestConnectorMetadata> metadata_;
  FilterInspector onCreateReadHandle_;
  DiscretePredicatesInspector onDiscretePredicates_;
  DeleteInspector onFinishDelete_;
  std::function<void()> onAbortDelete_;
  std::function<void()> onBeginWrite_;
  std::function<void()> onBeginDelete_;
  SessionInspector onListPartitions_;
};

/// The ConnectorFactory for the TestConnector can be configured with
/// any desired connector name in order to inject the TestConnector
/// into workflows which generate connectors using factory interfaces.
class TestConnectorFactory : public velox::connector::ConnectorFactory {
 public:
  explicit TestConnectorFactory(const char* name) : ConnectorFactory(name) {}

  std::shared_ptr<velox::connector::Connector> newConnector(
      const std::string& id,
      std::shared_ptr<const velox::config::ConfigBase> config = nullptr,
      folly::Executor* ioExecutor = nullptr,
      folly::Executor* cpuExecutor = nullptr) override;
};

class TestDataSink : public velox::connector::DataSink {
 public:
  TestDataSink(
      std::shared_ptr<TestTable> table,
      int64_t writeId,
      bool collectStats)
      : table_{std::move(table)},
        writeId_{writeId},
        collectColumnStatistics_(collectStats) {}

  /// Stages a copy of 'vector' in the table, which TestConnectorMetadata
  /// adds to the table in finishWrite or drops in abortWrite.
  void appendData(velox::RowVectorPtr vector) override;

  bool finish() override {
    return true;
  }

  std::vector<std::string> close() override {
    return {};
  }

  void abort() override {}

  Stats stats() const override {
    return {};
  }

 private:
  std::shared_ptr<TestTable> table_;
  const int64_t writeId_;
  bool collectColumnStatistics_;
};

/// Stages the row identifiers one row-level DELETE writer receives. The first
/// input column is $row_id. close() reports the staged identifiers as one
/// comma-separated fragment, which TestConnectorMetadata::finishDelete reads.
class TestDeleteDataSink : public velox::connector::DataSink {
 public:
  void appendData(velox::RowVectorPtr vector) override;

  bool finish() override {
    return true;
  }

  std::vector<std::string> close() override;

  void abort() override {}

  Stats stats() const override {
    return {};
  }

 private:
  std::vector<int64_t> rowIds_;
};

} // namespace facebook::axiom::connector

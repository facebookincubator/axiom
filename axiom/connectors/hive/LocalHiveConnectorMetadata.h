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

#include <utility>

#include "axiom/connectors/hive/HiveConnectorMetadata.h"
#include "axiom/connectors/hive/HiveMetadataConfig.h"
#include "axiom/connectors/hive/LocalTableMetadata.h"
#include "axiom/connectors/hive/StatisticsBuilder.h"
#include "folly/coro/Task.h"
#include "velox/common/base/Fs.h"
#include "velox/common/memory/HashStringAllocator.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/core/QueryCtx.h"
#include "velox/dwio/common/Options.h"

namespace facebook::axiom::connector::hive {

class LocalHiveSplitSource : public SplitSource {
 public:
  LocalHiveSplitSource(
      std::vector<const FileInfo*> files,
      velox::dwio::common::FileFormat format,
      const std::string& connectorId,
      std::string tableName,
      std::unordered_map<std::string, std::string> serdeParameters,
      std::shared_ptr<PartitionType> partitionType)
      : format_(format),
        connectorId_(connectorId),
        tableName_(std::move(tableName)),
        files_(std::move(files)),
        serdeParameters_(std::move(serdeParameters)),
        partitionType_(std::move(partitionType)) {}

  folly::coro::Task<SplitBatch> co_getSplits(uint32_t maxSplitCount) override;

  /// Returns the number of splits the source makes for a file of 'fileSize'
  /// bytes.
  static uint64_t numSplits(uint64_t fileSize);

 private:
  // Target number of bytes per split when partitioning files.
  static constexpr uint64_t kFileBytesPerSplit{128ULL << 20U};

  const velox::dwio::common::FileFormat format_;
  const std::string connectorId_;
  // Stands in for a table-unique id in $row_id. This connector has no
  // versioning or partition ids, so the file and row number carry the identity.
  const std::string tableName_;
  std::vector<const FileInfo*> files_;
  const std::unordered_map<std::string, std::string> serdeParameters_;
  // When non-null, used to assign a remotePartition to each split for bucketed
  // execution.
  const std::shared_ptr<PartitionType> partitionType_;
  size_t fileIdx_{0};
  int64_t splitWithinFile_{0};
};

class LocalHiveConnectorMetadata;

class LocalHiveSplitManager : public ConnectorSplitManager {
 public:
  explicit LocalHiveSplitManager(LocalHiveConnectorMetadata* metadata)
      : metadata_{metadata} {}

  folly::coro::Task<std::vector<PartitionHandlePtr>> co_listPartitions(
      const ConnectorSessionPtr& session,
      const velox::connector::ConnectorTableHandlePtr& tableHandle,
      velox::core::ExpressionEvaluator& evaluator) override;

  std::shared_ptr<SplitSource> getSplitSource(
      const ConnectorSessionPtr& session,
      const velox::connector::ConnectorTableHandlePtr& tableHandle,
      const std::vector<PartitionHandlePtr>& partitions,
      const std::shared_ptr<PartitionType>& partitionType,
      std::optional<double> samplePercentage) override;

 private:
  // The metadata that owns this split manager.
  LocalHiveConnectorMetadata* const metadata_;
};

// Write-time stats for a single partition (or the whole table if
// unpartitioned). Loaded from persisted .stats files during loadTable.
struct PartitionStats {
  // Partition key=value pairs. Empty for unpartitioned tables.
  folly::F14FastMap<std::string, std::optional<std::string>> partitionKeys;

  // Total number of rows in this partition.
  uint64_t numRows{0};

  // Per-column stats (min, max, numValues, numDistinct).
  // TODO: Store HLL sketches instead of NDV counts to allow for more
  // accurate aggregation across partitions.
  std::vector<ColumnStatistics> columnStats;
};

/// A HiveTableLayout backed by local files. Implements sampling by reading
/// local files and stores the file list inside 'this'.
class LocalHiveTableLayout : public HiveTableLayout {
 public:
  LocalHiveTableLayout(
      const std::string& label,
      const Table* table,
      LocalHiveConnectorMetadata& metadata,
      std::vector<const Column*> columns,
      std::optional<int32_t> numBuckets,
      const std::vector<const Column*>& partitioning,
      const std::vector<const Column*>& orderColumns,
      const std::vector<SortOrder>& sortOrder,
      std::vector<const Column*> lookupKeys,
      std::vector<const Column*> hivePartitionColumns,
      velox::dwio::common::FileFormat fileFormat,
      std::unordered_map<std::string, std::string> serdeParameters = {});

  bool supportsSampling() const override {
    return true;
  }

  SampleResult sample(
      const velox::connector::ConnectorTableHandlePtr& handle) const override;

  const std::vector<std::unique_ptr<const FileInfo>>& files() const {
    return files_;
  }

  void setFiles(std::vector<std::unique_ptr<const FileInfo>> files) {
    files_ = std::move(files);
  }

  /// Sets per-partition write-time stats loaded from persisted .stats files.
  void setPartitionStats(std::vector<PartitionStats> partitionStats) {
    partitionStats_ = std::move(partitionStats);
  }

  const std::unordered_map<std::string, std::string>& serdeParameters()
      const override {
    return serdeParameters_;
  }

  /// Like sample() above, but fills 'builders' with the data.
  std::pair<int64_t, int64_t> sample(
      const velox::connector::ConnectorTableHandlePtr& handle,
      float pct,
      const std::vector<velox::common::Subfield>& fields,
      velox::HashStringAllocator* allocator,
      std::vector<std::unique_ptr<StatisticsBuilder>>* statsBuilders) const;

  /// Returns estimated statistics by pruning files using the partition key and
  /// hidden column filters pushed into 'tableHandle', then aggregating per-file
  /// stats.
  folly::coro::Task<std::optional<FilteredTableStats>> co_estimateStats(
      ConnectorSessionPtr session,
      velox::connector::ConnectorTableHandlePtr tableHandle,
      velox::core::ExpressionEvaluator& evaluator,
      std::vector<std::string> columns,
      const FilterSelectivityEstimator& estimator) const override;

  /// Lists the partitions whose persisted stats match the partition-key
  /// filters pushed into 'tableHandle'. The total size is known only when every
  /// data column is fixed-width, as the stats record no column sizes.
  folly::coro::Task<std::optional<ScanSummary>> co_summarizeScan(
      ConnectorSessionPtr session,
      velox::connector::ConnectorTableHandlePtr tableHandle,
      velox::core::ExpressionEvaluator& evaluator,
      size_t maxPartitionNames) const override;

  /// Returns exact per-group row counts and per-column null counts from
  /// persisted partition stats, one group per distinct tuple of
  /// 'groupingColumns' values. Declines (nullopt) if a grouping column is not a
  /// partition column, if any filter pushed into 'tableHandle' is not
  /// partition-only, if 'tableHandle' is sampled, or if a grouping column's
  /// value is not available in the partition metadata.
  folly::coro::Task<std::optional<std::vector<MetadataCountGroup>>>
  co_metadataCounts(
      ConnectorSessionPtr session,
      velox::connector::ConnectorTableHandlePtr tableHandle,
      velox::core::ExpressionEvaluator& evaluator,
      std::vector<std::string> groupingColumns,
      std::vector<std::string> columns) const override;

  /// Reads the partitions of this layout's files and of the index table's
  /// files.
  folly::coro::Task<void> co_checkVectorIndexCoverage(
      ConnectorSessionPtr session,
      velox::connector::ConnectorTableHandlePtr tableHandle,
      velox::core::ExpressionEvaluator& evaluator,
      VectorIndexPtr index) const override;

  std::span<const Column* const> discretePredicateColumns() const override;

  /// Enumerates the partition-key tuples of 'columns' from persisted partition
  /// metadata, keeping partitions that match the filters pushed into
  /// 'tableHandle'.
  std::unique_ptr<DiscretePredicates> discretePredicates(
      const ConnectorSessionPtr& session,
      const std::vector<const Column*>& columns,
      velox::connector::ConnectorTableHandlePtr tableHandle) const override;

 private:
  // The metadata that owns this layout's table.
  LocalHiveConnectorMetadata& metadata_;
  std::vector<std::unique_ptr<const FileInfo>> files_;
  std::vector<std::unique_ptr<const FileInfo>> ownedFiles_;
  // Per-partition (or per-table for unpartitioned) write-time stats loaded
  // from persisted .stats files. Populated during loadTable.
  std::vector<PartitionStats> partitionStats_;
  std::unordered_map<std::string, std::string> serdeParameters_;
};

class LocalTable : public HiveTable {
 public:
  LocalTable(
      SchemaTableName name,
      velox::RowTypePtr type,
      bool bucketed,
      folly::F14FastMap<std::string, velox::Variant> options,
      std::vector<std::string> partitionColumnNames,
      folly::F14FastMap<std::string, std::string> columnComments,
      std::optional<std::string> comment,
      std::vector<std::string> primaryKey);

  const std::vector<const TableLayout*>& layouts() const override {
    return exportedLayouts_;
  }

  void addLayout(std::unique_ptr<LocalHiveTableLayout> layout) {
    exportedLayouts_.push_back(layout.get());
    layouts_.push_back(std::move(layout));
  }

  const std::vector<VectorIndexPtr>& vectorIndexes() const override {
    return vectorIndexes_;
  }

  /// Records that the table has 'index', whose storage tables the metadata
  /// created.
  void linkVectorIndex(VectorIndexPtr index) {
    vectorIndexes_.push_back(std::move(index));
  }

  // Creates or updates the default layout with the given files. Returns the
  // layout pointer.
  LocalHiveTableLayout* makeDefaultLayout(
      std::vector<std::unique_ptr<const FileInfo>> files,
      LocalHiveConnectorMetadata& metadata);

  std::optional<uint64_t> numRows() const override {
    return numRows_;
  }

  void incrementNumRows(uint64_t n) {
    numRows_ += n;
  }

 private:
  // Serializes initialization, e.g. exportedColumns_.
  mutable std::mutex mutex_;

  // Table layouts. For a Hive table this is normally one layout with all
  // columns included.
  std::vector<std::unique_ptr<TableLayout>> layouts_;

  // Copy of 'layouts_' for use in layouts().
  std::vector<const TableLayout*> exportedLayouts_;

  // The table's vector indexes (see vectorIndexes()).
  std::vector<VectorIndexPtr> vectorIndexes_;

  int64_t numRows_{0};
};

class LocalHiveConnectorMetadata : public HiveConnectorMetadata {
 public:
  static constexpr std::string_view kDefaultSchema = "default";

  /// 'rootPool' backs the metadata's schema-reader query context. Pass a root
  /// pool from a MemoryManager whose lifetime covers this metadata; tests with
  /// a standalone MemoryManager pass one from it so the pool is not orphaned
  /// when the global manager is reset.
  LocalHiveConnectorMetadata(
      velox::connector::hive::HiveConnector* hiveConnector,
      std::shared_ptr<velox::memory::MemoryPool> rootPool);

  TablePtr findTable(const SchemaTableName& tableName) override;

  std::vector<std::string> listSchemaNames(
      const ConnectorSessionPtr& session) override {
    return {std::string(kDefaultSchema)};
  }

  bool schemaExists(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) override {
    return schemaName == kDefaultSchema;
  }

  std::vector<std::string> listTableNames(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) override;

  ConnectorSplitManager* splitManager() override {
    ensureInitialized();
    return &splitManager_;
  }

  velox::dwio::common::FileFormat fileFormat() const {
    return format_;
  }

  const std::shared_ptr<velox::connector::ConnectorQueryCtx>&
  connectorQueryCtx() const {
    return connectorQueryCtx_;
  }

  velox::connector::hive::HiveConnector* hiveConnector() const {
    return hiveConnector_;
  }

  /// Returns the metadata configuration (data path, file format, etc.).
  const std::shared_ptr<HiveMetadataConfig>& hiveMetadataConfig() const {
    return hiveMetadataConfig_;
  }

  /// Rereads the contents of the data path and re-creates the tables
  /// and stats. This is used in tests after adding tables.
  void reinitialize();

  /// returns the set of known tables. This is not part of the
  /// ConnectorMetadata API. This This is only needed for running the
  /// DuckDB parser on testing queries since the latter needs a set of
  /// tables for name resolution.
  const folly::F14FastMap<std::string, std::shared_ptr<LocalTable>>& tables()
      const {
    ensureInitialized();
    return tables_;
  }

  std::shared_ptr<velox::core::QueryCtx> makeQueryCtx(
      const std::string& queryId);

  RowsFuture finishWrite(
      const ConnectorSessionPtr& session,
      const ConnectorWriteHandlePtr& handle,
      const std::vector<velox::RowVectorPtr>& writeResults,
      velox::RowVectorPtr groupingKeys,
      std::vector<std::vector<ColumnStatistics>> groupStats) override;

  RowsFuture finishDelete(
      const ConnectorSessionPtr& session,
      const ConnectorDeleteHandlePtr& handle,
      const std::vector<velox::RowVectorPtr>& writeResults) override;

  velox::ContinueFuture abortWrite(
      const ConnectorSessionPtr& session,
      const ConnectorWriteHandlePtr& handle) noexcept override;

  std::string prepareWriteLocation(
      const ConnectorSessionPtr& /*session*/,
      const SchemaTableName& tableName) const override {
    return tablePath(tableName);
  }

  std::optional<std::string> makeStagingDirectory(
      const SchemaTableName& tableName) const override;

  bool dropTable(
      const ConnectorSessionPtr& session,
      const SchemaTableName& tableName,
      bool ifExists,
      bool explain) override;

  folly::coro::Task<VectorIndexWriteHandlePtr> co_beginVectorIndexWrite(
      ConnectorSessionPtr session,
      VectorIndexPtr index) override;

  /// Reads each index partition's codec from the statistics of its 'codec_id'
  /// column, and its number of embeddings from those of its 'local_index'
  /// column.
  folly::coro::Task<int64_t> co_finishVectorIndexWrite(
      ConnectorSessionPtr session,
      VectorIndexWriteHandlePtr handle) override;

  folly::coro::Task<void> co_abortVectorIndexWrite(
      ConnectorSessionPtr session,
      VectorIndexWriteHandlePtr handle) override;

  /// Shortcut for dropTable(session, tableName, true, false).
  bool dropTableIfExists(const SchemaTableName& tableName) {
    return dropTable(nullptr, tableName, true, /*explain=*/false);
  }

  bool dropTableIfExists(std::string_view tableName) {
    return dropTableIfExists(
        {std::string(kDefaultSchema), std::string(tableName)});
  }

  /// Loads or reloads a table from disk, discovering any new files.
  /// This is useful when files are manually added to a table directory.
  void reloadTableFromPath(const SchemaTableName& tableName);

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

  /// Keeps the index's record in its table's '.schema'. The index's
  /// partitions are the table's: its properties may not include
  /// partitioned_by. Its properties beyond its own apply to its storage tables
  /// named after the table and the index, e.g. products__i__codecs.
  folly::coro::Task<bool> co_doAddVectorIndex(
      ConnectorSessionPtr session,
      TablePtr table,
      ResolvedVectorIndex resolved,
      bool ifNotExists,
      bool explain) override;

  bool doDropVectorIndex(
      const ConnectorSessionPtr& session,
      const TablePtr& table,
      std::string_view name,
      bool ifExists,
      bool explain) override;

  folly::coro::Task<TablePtr> co_doCreateTable(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      TableDefinition definition,
      std::vector<ResolvedVectorIndex> vectorIndexes,
      bool ifNotExists,
      bool explain) override;

 private:
  std::string tablePath(const SchemaTableName& tableName) const {
    return fmt::format(
        "{}/{}", hiveMetadataConfig_->localDataPath(), tableName.table);
  }

  // Used to lazy initialize this in ensureInitialized() and to implement
  // reinitialize().
  void initialize();
  void ensureInitialized() const override;
  void makeQueryCtx();
  void makeConnectorQueryCtx();
  void readTables(std::string_view path);
  void loadTable(std::string_view tableName, const fs::path& tablePath);

  // Loads persisted write-time stats from .stats files and stores them in the
  // layout. Sets table-level row count and column stats.
  void loadTableWithWriteTimeStats(
      std::shared_ptr<LocalTable> table,
      LocalHiveTableLayout* layout,
      const fs::path& tablePath);

  std::shared_ptr<LocalTable> findTableLocked(std::string_view name) const;

  // Creates the vector index storage tables 'storageTables' declares, then
  // calls 'publish' to record them, and returns their names. Drops the tables
  // it created if creating one or 'publish' fails. With 'explain', performs
  // the checks of creating them, creates nothing and returns no names.
  folly::coro::Task<std::vector<SchemaTableName>> co_createStorageTables(
      ConnectorSessionPtr session,
      std::vector<std::pair<SchemaTableName, TableDefinition>> storageTables,
      bool explain,
      const std::function<void()>& publish);

  // The stats a write persists and the partition directories it adds.
  struct WriteStats {
    // Each .stats file to write, by directory: one per partition the write
    // creates or replaces, none for a partitioned write of no rows, or one in
    // the table directory for an unpartitioned table, merged with the stats of
    // prior writes since such an insert appends.
    std::vector<std::pair<std::string, PersistedStats>> files;
    std::vector<fs::path> partitions;
  };

  // Returns the stats of writing 'rows' rows to the table at 'targetPath',
  // from finishWrite's 'groupingKeys' and 'groupStats'.
  static WriteStats writeStats(
      const std::string& targetPath,
      bool partitioned,
      uint64_t rows,
      const velox::RowVectorPtr& groupingKeys,
      std::vector<std::vector<ColumnStatistics>> groupStats);

  // Removes the partitions 'partitions', directories under the table
  // directory of 'table', from the storage tables of each vector index of
  // 'table'. Removes all of each index's data when 'table' has no partition
  // columns. Requires 'mutex_'.
  void removeFromVectorIndexes(
      const Table& table,
      const std::vector<std::filesystem::path>& partitions);

  // Throws a user error if 'tableName' is a storage table of a vector index:
  // it goes only with its index. Requires 'mutex_' held.
  void checkNotVectorIndexStorage(const SchemaTableName& tableName) const;

  // Removes the partitions selected by 'handle's filters and returns the
  // number of rows they held. Every filter is on a partition column, so either
  // all rows of a partition match or none do.
  std::optional<int64_t> removePartitions(const HiveDeleteWriteHandle& handle);

  mutable std::mutex mutex_;
  mutable bool initialized_{false};
  std::shared_ptr<velox::memory::MemoryPool> rootPool_;
  std::shared_ptr<velox::memory::MemoryPool> schemaPool_;
  std::shared_ptr<velox::core::QueryCtx> queryCtx_;
  std::shared_ptr<velox::connector::ConnectorQueryCtx> connectorQueryCtx_;
  velox::dwio::common::FileFormat format_{
      velox::dwio::common::FileFormat::UNKNOWN};
  folly::F14FastMap<std::string, std::shared_ptr<LocalTable>> tables_;
  LocalHiveSplitManager splitManager_;
  std::shared_ptr<HiveMetadataConfig> hiveMetadataConfig_;
};

} // namespace facebook::axiom::connector::hive

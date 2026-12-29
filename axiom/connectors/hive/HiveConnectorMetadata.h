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

#include <span>
#include <string_view>

#include "axiom/connectors/ConnectorMetadata.h"
#include "folly/CppAttributes.h"
#include "velox/connectors/common/PartitionValue.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveDataSink.h"
#include "velox/dwio/common/Options.h"

namespace facebook::axiom::connector::hive {

using PartitionKeyValues =
    folly::F14FastMap<std::string, std::optional<std::string>>;

/// Parsing modes for Hive partition values in the current query.
struct PartitionValueParsingOptions {
  velox::connector::PartitionValue::TimestampMode timestampMode;
  velox::connector::PartitionValue::DateMode dateMode;
};

/// Supplies a compiled partition filter and its engine-owned evaluator.
struct PartitionFilterEvaluation {
  velox::core::ExpressionEvaluator& evaluator;
  velox::exec::ExprSet& expression;
};

/// Describes a single partition of a Hive table. If the table is
/// bucketed, this resolves to a single file. If the table is
/// partitioned and not bucketed, this resolves to a leaf
/// directory. If the table is not bucketed and not partitioned,
/// this resolves to the directory corresponding to the table.
struct HivePartitionHandle : public PartitionHandle {
  HivePartitionHandle(
      PartitionKeyValues partitionKeys,
      std::optional<int32_t> tableBucketNumber)
      : partitionKeys(std::move(partitionKeys)),
        tableBucketNumber(tableBucketNumber) {}

  const PartitionKeyValues partitionKeys;
  const std::optional<int32_t> tableBucketNumber;
};

/// For Hive, 'partition' means 'bucket'. Carries the native bucket count
/// and a (possibly smaller) partition count produced by scaleDown.
class HivePartitionType : public connector::PartitionType {
 public:
  /// Constructs an unscaled HivePartitionType. The partition count equals
  /// 'numBuckets'.
  HivePartitionType(
      int32_t numBuckets,
      std::vector<velox::TypePtr> partitionKeyTypes)
      : HivePartitionType(
            numBuckets,
            numBuckets,
            std::move(partitionKeyTypes)) {}

  /// Constructs a scaled HivePartitionType where the partition count
  /// ('numPartitions') is less than or equal to the table's native bucket
  /// count ('numBuckets').
  HivePartitionType(
      int32_t numBuckets,
      int32_t numPartitions,
      std::vector<velox::TypePtr> partitionKeyTypes);

  std::shared_ptr<PartitionType> copartition(
      const PartitionType& any) const override;

  /// Returns a HivePartitionType whose partition count is
  /// min(numBuckets, maxPartitions). The native bucket count is preserved;
  /// the partition count drives the fragment's numRemotePartitions, and
  /// makeSpec maps native buckets onto partitions via modulo.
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

  /// Number of split groups: the bucket count. Split groupIds lie in
  /// [0, numBuckets()), independent of the (possibly smaller) partition
  /// count.
  int32_t numGroups() const override {
    return numBuckets_;
  }

  /// Native bucket count of the underlying Hive table layout.
  int32_t numBuckets() const {
    return numBuckets_;
  }

  /// Maps a native bucket index to a partition index.
  int32_t mapBucketToPartition(int32_t bucket) const {
    return (bucket % numBuckets_) % numPartitions_;
  }

  std::string toString() const override;

 private:
  const int32_t numBuckets_;
  const int32_t numPartitions_;
  const std::vector<velox::TypePtr> partitionKeyTypes_;
};

class HiveTable : public Table {
 public:
  static constexpr auto kPath = "$path";
  static constexpr auto kFileSize = "$file_size";
  static constexpr auto kBucket = "$bucket";
  static constexpr auto kRowId = "$row_id";

  /// Zero-based position of the row within the file it was read from. Unique
  /// within a file, not within the table.
  static constexpr auto kRowNumber = "$row_number";

  /// Identifies the file a row was read from. With kRowNumber it addresses a
  /// row physically, which is what a row-level delete records.
  static constexpr auto kRowGroupId = "$row_group_id";

  /// Type of kRowId, a contract with the connector's execution side: it takes
  /// a 5-field ROW and addresses the fields by position, filling the first
  /// from the reader and the rest from the split. The two change together.
  /// The fields identify a row to the delete logic and are not meant to be
  /// read for anything else.
  static const velox::RowTypePtr& rowIdType() {
    static const velox::RowTypePtr kType = velox::ROW({
        {"rownumber", velox::BIGINT()},
        {"rowgroupid", velox::VARCHAR()},
        {"metadataversion", velox::BIGINT()},
        {"partitionid", velox::BIGINT()},
        {"rowguid", velox::VARCHAR()},
    });
    return kType;
  }

  HiveTable(
      SchemaTableName name,
      velox::RowTypePtr type,
      bool bucketed,
      bool includeHiddenColumns,
      folly::F14FastMap<std::string, velox::Variant> options,
      std::vector<std::string> partitionColumnNames = {},
      folly::F14FastMap<std::string, std::string> columnComments = {},
      std::optional<std::string> comment = std::nullopt,
      std::vector<std::string> primaryKey = {});

  /// Recognizes the ds/ts partition convention and returns those columns
  /// finest-grained first (ts before ds).
  std::vector<std::string> ioColumnPriority() const override;
};

/// Describes a Hive table layout. Adds a file format and a list of
/// Hive partitioning columns and an optional bucket count to the base
/// TableLayout. The partitioning in TableLayout referes to bucketing.
/// 'numBuckets' is the number of Hive buckets if
/// 'partitionColumns' is not empty. 'hivePartitionColumns' refers to Hive
/// partitioning, i.e. columns whose value gives a directory in the file storage
/// tree.
class HiveTableLayout : public TableLayout {
 public:
  /// @param numPartitions Hive's bucket count.
  /// @param partitionedByColumns Hive's bucketed-by keys.
  /// @param sortedByColumns Hive's sorted-by keys. Applies within a single
  /// bucket.
  /// @param sortOrder Sorting order for 'sortedByColumns'. 1:1 with
  /// 'sortedByColumns'.
  /// @param hivePartitionedByColumns Hive's partitioned-by keys.
  HiveTableLayout(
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
      velox::dwio::common::FileFormat fileFormat);

  /// Evaluates 'filter' once over a batch of partition-key values and returns
  /// the indices of matching partitions. SQL NULL results do not match.
  static std::vector<velox::vector_size_t> evaluatePartitionFilter(
      std::span<const PartitionKeyValues> partitions,
      const velox::RowTypePtr& partitionType,
      const PartitionValueParsingOptions& parsingOptions,
      const PartitionFilterEvaluation& filter);

  /// Returns the statistics a partition listing gives for each of
  /// 'partitionColumns' over 'partitions', in the order of 'partitionColumns':
  /// the exact number of distinct non-null values, and their bounds. A key that
  /// is null in every partition has no bounds. Null counts are left to the
  /// caller, which knows how many rows each partition holds. Fails if a
  /// partition lacks one of 'partitionColumns'.
  static std::vector<ColumnStatistics> partitionColumnStats(
      std::span<const PartitionKeyValues> partitions,
      const velox::RowType& partitionColumns,
      const PartitionValueParsingOptions& parsingOptions);

  /// Resolves partition-value parsing modes with the same FileConfig accessors
  /// as the file reader.
  static PartitionValueParsingOptions partitionValueParsingOptions(
      const velox::connector::FileConfig& config,
      const velox::config::ConfigBase* session);

  /// Resolves partition-value parsing modes for 'session', whose properties
  /// override 'config'.
  static PartitionValueParsingOptions partitionValueParsingOptions(
      const velox::connector::FileConfig& config,
      const ConnectorSession& session);

  velox::dwio::common::FileFormat fileFormat() const {
    return fileFormat_;
  }

  const std::vector<const Column*>& hivePartitionColumns() const {
    return hivePartitionColumns_;
  }

  /// Returns the names and types of hivePartitionColumns().
  const velox::RowTypePtr& hivePartitionColumnsType() const {
    return hivePartitionColumnsType_;
  }

  /// Returns the filters of 'handle' if partition metadata alone determines
  /// which rows it reads, or why it does not: 'handle' has a remaining filter,
  /// a sample, or a filter on a column that is not a Hive partition column. A
  /// sample keeps an unknown subset of the rows.
  folly::Expected<velox::common::SubfieldFilters, std::string> partitionFilters(
      const velox::connector::hive::HiveTableHandle& handle) const;

  /// Returns the columns stored in data files: rowType() without the Hive
  /// partition columns.
  velox::RowTypePtr dataColumns() const;

  /// Converts a Hive partition-key string to a Variant of 'type'. Fails for a
  /// type that cannot appear as a partition key.
  static velox::Variant partitionValueToVariant(
      std::string_view value,
      const velox::Type& type);

  std::optional<int32_t> numBuckets() const {
    return bucketProperty_ == nullptr
        ? std::nullopt
        : std::optional<int32_t>(bucketProperty_->bucketCount());
  }

  /// Returns the table's bucketing, or nullptr if the table is not bucketed.
  const velox::connector::hive::HiveBucketPropertyPtr& bucketProperty() const {
    return bucketProperty_;
  }

  /// Estimates statistics for a bucket identity in [0, numBuckets), assuming
  /// uniform hashing across buckets. An absent bucket count gives all-null
  /// statistics. The caller must establish that the scan's files use this
  /// bucketing to report non-null identities.
  static ColumnStatistics bucketColumnStats(
      std::optional<int32_t> numBuckets,
      uint64_t numRows);

  /// Statistics for "$path" over 'numFiles' data files holding 'numRows' rows.
  /// Each file has one path, so "$path" has 'numFiles' distinct values and no
  /// nulls.
  static ColumnStatistics pathColumnStats(int64_t numFiles, uint64_t numRows);

  std::shared_ptr<const PartitionType> partitionType() const override {
    return partitionType_;
  }

  /// Returns SerDe parameters for this layout. Default implementation returns
  /// empty map. Derived classes can override to provide actual parameters.
  virtual const std::unordered_map<std::string, std::string>& serdeParameters()
      const {
    static const std::unordered_map<std::string, std::string> kEmpty;
    return kEmpty;
  }

  velox::connector::ColumnHandlePtr createColumnHandle(
      const ConnectorSessionPtr& session,
      const std::string& columnName,
      std::vector<velox::common::Subfield> subfields = {},
      std::optional<velox::TypePtr> castToType = std::nullopt,
      SubfieldMapping subfieldMapping = {}) const override;

  ConnectorReadHandlePtr createReadHandle(
      const ConnectorSessionPtr& session,
      int32_t tableReferenceId,
      std::vector<velox::connector::ColumnHandlePtr> columnHandles,
      velox::core::ExpressionEvaluator& evaluator,
      std::vector<velox::core::TypedExprPtr> filters,
      std::vector<int32_t>& rejectedFilterIndices,
      velox::RowTypePtr dataColumns,
      std::optional<LookupKeys> lookupKeys) const override;

 protected:
  // Folds, into 'stats', the selectivity and refined column statistics of the
  // accepted filters not already reflected in partition-level statistics: the
  // single-column subfield filters on non-partition columns and the TypedExpr
  // remaining filter, both read from 'handle'. Shared by connectors that derive
  // a base estimate from partition metadata (e.g. LocalHive, Prism) and own
  // the remaining filters.
  //
  // A filter on "$bucket", when the table is bucketed, or on "$path", when
  // 'numFiles' (the number of files the scan's partitions hold) is set, keeps
  // a fraction of the bucket identities or of the files: a fraction of the
  // files. With both, a file's path determines its bucket, so the smaller
  // fraction is used. The rows and raw input rows are scaled by it, with or
  // without column statistics, assuming files of equal size, and it is
  // returned for a caller that also counts the files' splits. Filters on other
  // columns with one value per file, such as "$file_size", are estimated like
  // filters on data columns.
  //
  // The other filters are estimated together over the column statistics in
  // 'stats', and reduce only the rows; a no-op without column statistics.
  double foldNonPartitionFilterStats(
      const velox::connector::hive::HiveTableHandle& handle,
      const FilterSelectivityEstimator& estimator,
      std::optional<int64_t> numFiles,
      FilteredTableStats& stats) const;

  // Returns the non-partition columns the filters in 'handle' read. Their
  // statistics are what estimating those filters needs, even when the
  // optimizer did not request the columns. A column read only inside a lambda
  // body is not reported; the estimate then falls back to a default for that
  // filter.
  std::vector<const Column*> nonPartitionFilterColumns(
      const velox::connector::hive::HiveTableHandle& handle) const;

  // Returns true if partition metadata alone determines which rows 'handle'
  // reads (see partitionFilters).
  bool hasOnlyPartitionFilters(
      const velox::connector::hive::HiveTableHandle& handle) const;

  // Returns the names in 'requested' followed by the columns from
  // `nonPartitionFilterColumns` that are not already there and that 'hasStats'
  // reports statistics for. Statistics for a column without any would be
  // synthesized, which reads as a filter that passes nothing.
  std::vector<std::string> withFilterColumns(
      const velox::connector::hive::HiveTableHandle& handle,
      const std::vector<std::string>& requested,
      const std::function<bool(const std::string&)>& hasStats) const;

  const velox::dwio::common::FileFormat fileFormat_;
  const std::vector<const Column*> hivePartitionColumns_;
  const velox::RowTypePtr hivePartitionColumnsType_;
  const std::shared_ptr<const HivePartitionType> partitionType_;
  // The table's bucketing, which the scan and write handles carry; nullptr if
  // the table is not bucketed.
  const velox::connector::hive::HiveBucketPropertyPtr bucketProperty_;
};

/// Drops the per-column statistics past the first 'numColumns', which a
/// connector added only to estimate the filters in its own read handle.
void trimColumnStats(FilteredTableStats& stats, size_t numColumns);

class HiveConnectorWriteHandle : public ConnectorWriteHandle {
 public:
  HiveConnectorWriteHandle(
      velox::connector::hive::HiveInsertTableHandlePtr veloxHandle,
      velox::RowTypePtr resultType,
      TablePtr table,
      WriteKind kind)
      : ConnectorWriteHandle{std::move(veloxHandle), std::move(resultType)},
        table_{std::move(table)},
        kind_{kind},
        statsGroupingKeys_{table_->layouts()
                               .at(0)
                               ->as<HiveTableLayout>()
                               ->hivePartitionColumnsType()
                               ->names()} {}

  const TablePtr& table() const {
    return table_;
  }

  WriteKind kind() const {
    return kind_;
  }

  const std::vector<std::string>& statsGroupingKeys() const override {
    return statsGroupingKeys_;
  }

 private:
  const TablePtr table_;
  const WriteKind kind_;
  std::vector<std::string> statsGroupingKeys_;
};

/// What the writers wrote to one partition, as their commit messages report
/// it.
struct PartitionWriteInfo {
  /// Number of rows written.
  int64_t rowCount{0};
  /// Bytes written to storage, after encoding and compression.
  int64_t size{0};
  /// Bytes of the written rows in memory, before encoding and compression.
  int64_t rawSize{0};
  /// Number of files written.
  int32_t fileCount{0};
  /// Target file names the writers produced for this partition.
  std::vector<std::string> fileNames;
  /// Whether the writers report the partition's update mode as OVERWRITE: the
  /// commit replaces the partition if it exists.
  bool overwrite{false};

  /// Parses the commit messages in the writers' 'results', keyed by partition
  /// name: "" for an unpartitioned table.
  static folly::F14FastMap<std::string, PartitionWriteInfo> parse(
      const std::vector<velox::RowVectorPtr>& results);
};

/// A key the rows of a bucket are sorted by. A `sorted_by` entry names the
/// key's column and, optionally, a direction, as in 'ds DESC'; ascending is
/// the default. Nulls go where the direction puts them: first ascending and
/// last descending, the only pairings Hive can state.
struct SortKey {
  std::string column;
  SortOrder order;

  /// Parses the entries of a `sorted_by` option. Fails on an entry that is not
  /// a column name followed by an optional ASC or DESC.
  static std::vector<SortKey> parse(const std::vector<std::string>& entries);

  /// Renders 'keys' back as `sorted_by` entries.
  static std::vector<std::string> toEntries(const std::vector<SortKey>& keys);
};

/// The full list of options accepted for createTable.
/// Any specified options not listed below will trigger
/// a validation error during table create.
class HiveWriteOptions {
 public:
  /// Comma-delimited list of columns to bucket the table by.
  /// "bucket_count" must also be specified if this option is set.
  /// The default is no bucketing columns.
  static constexpr auto kBucketedBy = "bucketed_by";

  /// The number of buckets to create the table with. The number
  /// of buckets must be an integer power of 2. "bucketed_by" must
  /// also be specified if this option is set.
  static constexpr auto kBucketCount = "bucket_count";

  /// Comma-delimited list of columns to partition the table by.
  /// The default is no partition columns.
  static constexpr auto kPartitionedBy = "partitioned_by";

  /// Comma-delimited list of sorting columns. Sorting is only
  /// supported for bucketed tables and sorting is only applied
  /// to individual buckets. The default is no sorting columns.
  static constexpr auto kSortedBy = "sorted_by";

  /// The table storage format. See velox::dwio::common::FileFormat.
  /// The default is DWRF format.
  static constexpr auto kFormat = "format";

  /// The table compression kind. See velox::common::CompressionKind.
  /// The default is ZSTD compression.
  static constexpr auto kCompressionKind = "compression_kind";

  /// Field delimiter for TEXT format files.
  static constexpr auto kFieldDelim = "field.delim";

  /// Null string format for TEXT format files.
  static constexpr auto kSerializationNullFormat = "serialization.null.format";
};

/// Write handle for a delete the connector carries out against partition
/// metadata, with no writer and no plan. Holds the filters that select the
/// partitions to remove, all of them on partition columns. The filters are
/// resolved to a partition list at commit, which can be long and so is not
/// materialized here.
class HiveDeleteWriteHandle : public ConnectorDeleteHandle {
 public:
  HiveDeleteWriteHandle(TablePtr table, velox::common::SubfieldFilters filters)
      : table_{std::move(table)}, filters_{std::move(filters)} {}

  const TablePtr& table() const {
    return table_;
  }

  const velox::common::SubfieldFilters& filters() const {
    return filters_;
  }

  std::string toString() const override;

 private:
  const TablePtr table_;
  const velox::common::SubfieldFilters filters_;
};

class HiveConnectorMetadata : public ConnectorMetadata {
 public:
  /// @param includeHiddenColumns is an indicator to include hidden columns in
  /// HiveTable creation, i.e. including cols: HiveTable::kPath,
  /// HiveTable::kBucket, HiveTable::kFileSize, HiveTable::kRowId apart from
  /// the original physical schema.
  explicit HiveConnectorMetadata(
      velox::connector::hive::HiveConnector* hiveConnector,
      bool includeHiddenColumns = true)
      : hiveConnector_(hiveConnector),
        includeHiddenColumns_{includeHiddenColumns} {}

  /// Hands an INSERT or VECTOR_INDEX_REFRESH to the writers as a write to an
  /// existing table, so they report the update mode of each partition the
  /// commit applies. A VECTOR_INDEX_REFRESH overwrites existing partitions; an
  /// INSERT overwrites them when the Hive session property
  /// 'insert_existing_partitions_behavior' says so.
  ConnectorWriteHandlePtr beginWrite(
      const ConnectorSessionPtr& session,
      const TablePtr& table,
      WriteKind kind,
      bool explain) override;

  DeleteLayout deleteLayout(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      bool exact) override;

  ConnectorDeleteHandlePtr beginDelete(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      const DeleteLayout& layout,
      bool explain) override;

 protected:
  // Returns the table 'readHandle' reads, or nullptr if it no longer exists.
  virtual TablePtr tableFromReadHandle(const ConnectorReadHandle& readHandle);

  // Returns the handle for a delete of the rows 'filters' select, all of them
  // on partition columns. A connector overrides this to carry its own
  // description of the delete.
  virtual ConnectorDeleteHandlePtr makeDeleteWriteHandle(
      const TablePtr& table,
      velox::common::SubfieldFilters filters) const;

  // Returns the handle for a delete that records the rows it removes, for the
  // rows 'readHandle' selects. Returns nullptr when the connector removes rows
  // only by dropping whole partitions.
  virtual ConnectorDeleteHandlePtr makeRowLevelDeleteWriteHandle(
      const ConnectorSessionPtr& /*session*/,
      const TablePtr& /*table*/,
      const ConnectorReadHandle& /*readHandle*/,
      bool /*explain*/) const {
    return nullptr;
  }

  // Returns the row-level DELETE layout, or nullopt when this connector
  // supports only metadata-only DELETE.
  virtual std::optional<DeleteLayout> makeRowLevelDeleteLayout(
      const ConnectorSessionPtr& /*session*/,
      const TablePtr& /*table*/,
      const ConnectorReadHandle& /*readHandle*/) const {
    return std::nullopt;
  }

  virtual void ensureInitialized() const {}

  virtual void validateOptions(
      const folly::F14FastMap<std::string, velox::Variant>& options) const;

  /// Fails if 'table' cannot be written. Called for an explained write as well
  /// as an executed one.
  virtual void checkTableWritable(const Table& /*table*/) const {}

  /// Prepares and returns the filesystem path for writing the specified table.
  virtual std::string prepareWriteLocation(
      const ConnectorSessionPtr& session,
      const SchemaTableName& tableName) const = 0;

  /// Optionally, create a staging directory for the specified table.
  /// This directory, if provided, will be used for insert/delete/update into
  /// this table.
  /// @return The filesystem path of the staging directory.
  virtual std::optional<std::string> makeStagingDirectory(
      const SchemaTableName& tableName) const = 0;

  velox::connector::hive::HiveConnector* const hiveConnector_;

  bool includeHiddenColumns_{true};
};

} // namespace facebook::axiom::connector::hive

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

#include <functional>
#include "axiom/common/Enums.h"
#include "axiom/common/SchemaFunctionName.h"
#include "axiom/common/SchemaProcedureName.h"
#include "axiom/common/SchemaTableName.h"
#include "axiom/common/SchemaTypeName.h"
#include "axiom/connectors/ConnectorReadHandle.h"
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/connectors/ConnectorSplitManager.h"
#include "axiom/connectors/TableDefinition.h"
#include "axiom/connectors/VectorIndex.h"
#include "folly/CppAttributes.h"
#include "folly/coro/Task.h"
#include "velox/common/Casts.h"
#include "velox/connectors/Connector.h"
#include "velox/type/Subfield.h"
#include "velox/type/Type.h"
#include "velox/type/Variant.h"

namespace facebook::velox::core {
// Forward declare because used in sampling and filtering APIs in
// abstract Connector. The abstract interface does not depend on
// core:: but implementations do.
class ITypedExpr;
using TypedExprPtr = std::shared_ptr<const ITypedExpr>;

class PartitionFunctionSpec;
using PartitionFunctionSpecPtr =
    std::shared_ptr<const core::PartitionFunctionSpec>;
} // namespace facebook::velox::core

namespace facebook::velox::common {
class Filter;
} // namespace facebook::velox::common

namespace facebook::axiom::optimizer {
class Node;
} // namespace facebook::axiom::optimizer

/// Base classes for schema elements used in execution. A ConnectorMetadata
/// provides access to table information. A Table has a TableLayout for each of
/// its physical organizations, e.g. base table, index, column group, sorted
/// projection etc. A TableLayout has partitioning and ordering properties and a
/// set of Columns. A Column has ColumnStatistics. A TableLayout combined with
/// Column and Subfield selection and optional filters and lookup keys produces
/// a ConnectorReadHandle. The Velox handle it wraps goes into the table scan
/// or index lookup PlanNode, and split enumeration takes the
/// ConnectorReadHandle itself. Derived classes of the above connect to
/// different metadata stores and provide different metadata, e.g. order,
/// partitioning, bucketing etc.
namespace facebook::axiom::connector {

class TableLayout;

/// Represents statistics of a column. The statistics may represent the column
/// across the table or may be calculated over a sample of a layout of the
/// table. All fields are optional.
struct ColumnStatistics {
  /// Empty for top level column. Struct member name or string of key for struct
  /// or flat map subfield.
  std::string name;

  /// If true, the column cannot have nulls.
  bool nonNull{false};

  /// Observed percentage of nulls. 0 does not mean that there are no nulls.
  float nullPct{0};

  /// Minimum observed value for comparable scalar column.
  std::optional<velox::Variant> min;

  /// Maximum observed value for a comparable scalar column.
  std::optional<velox::Variant> max;

  /// For string, varbinary, array and map, the maximum observed number of
  /// characters/bytes/elements/key-value pairs.
  std::optional<int32_t> maxLength;

  /// Percentage of values where the next row is > the previous. 50 for a random
  /// distribution, 0 for descending, 100 for ascending.
  std::optional<float> ascendingPct;

  std::optional<float> descendingPct;

  /// Average count of characters/bytes/elements/key-value pairs.
  std::optional<int32_t> avgLength;

  /// Average size of the column's value per row in bytes, including nested
  /// children. Null rows count toward the average. Not populated for
  /// fixed-width types, whose size comes from the type.
  std::optional<int32_t> avgSizeInBytes;

  /// Estimated number of distinct values. Not specified for complex types.
  std::optional<int64_t> numDistinct;

  /// Count of non-nulls.
  int64_t numValues{0};

  /// For a VECTOR_INDEX column, the number of embeddings in its indexes.
  std::optional<int64_t> numEmbeddings;

  /// For complex type columns, statistics of children. For array, contains one
  /// element describing the array elements. For struct, has one element for
  /// each member. For map, has an element for keys and one for values. For flat
  /// map, may have one element for each key. In all cases, stats may be
  /// missing.
  std::vector<ColumnStatistics> children;
};

/// Result of estimating a conjunction of filters against column statistics.
struct FilterEstimate {
  /// Estimated fraction of rows in [0, 1] that pass all filters.
  double selectivity{1.0};

  /// Refined statistics for columns constrained by the filters, keyed by column
  /// name. A column absent from the map is not constrained by the filters, so
  /// its input statistics still apply. Present entries reflect the narrowed
  /// value range, distinct count and null fraction of rows that pass the
  /// filters.
  folly::F14FastMap<std::string, ColumnStatistics> columnStats;
};

/// A column's statistics paired with its type, keyed by column name and passed
/// to FilterSelectivityEstimator::estimate. 'type' is authoritative (from the
/// table schema), not inferred from the statistics: the estimator interprets
/// min/max bounds and filter values as this type. Non-owning -- 'type' must
/// outlive the estimate() call, which it does, as the caller holds the schema.
struct TypedColumnStatistics {
  const velox::Type* type;
  ColumnStatistics stats;
};

/// Optional shared helper for estimating the selectivity and refined per-column
/// statistics of a conjunction of filters from column statistics. Offered to
/// TableLayout::co_estimateStats -- analogous to the ExpressionEvaluator
/// offered to a DataSource -- so a connector need not reimplement selectivity
/// math. A connector may use it, use part of it, or estimate with its own logic
/// instead; it is a convenience, not a required dependency.
class FilterSelectivityEstimator {
 public:
  virtual ~FilterSelectivityEstimator() = default;

  /// Estimates the fraction of rows that pass all 'filters' (a conjunction) and
  /// the refined per-column statistics of the surviving rows, given
  /// 'columnStats' keyed by column name. Filters or columns the estimator
  /// cannot analyze fall back to a default estimate, so the selectivity is
  /// always a usable fraction.
  virtual FilterEstimate estimate(
      const std::vector<velox::core::TypedExprPtr>& filters,
      const folly::F14FastMap<std::string, TypedColumnStatistics>& columnStats)
      const = 0;

  /// Overload for connectors whose accepted filters are single-column
  /// common::Filters (e.g. Hive subfield filters), keyed by column name. Each
  /// column has at most one filter (a conjunction of same-column predicates is
  /// a single Filter). Shares the selectivity and refinement math with the
  /// TypedExpr overload.
  virtual FilterEstimate estimate(
      const folly::F14FastMap<std::string, const velox::common::Filter*>&
          filters,
      const folly::F14FastMap<std::string, TypedColumnStatistics>& columnStats)
      const = 0;
};

/// Base class for column. The column's name and type are immutable but the
/// stats may be set multiple times.
class Column {
 public:
  virtual ~Column() = default;

  /// @param name Name of the column. Cannot be empty. Column names within a
  /// table must be unique.
  /// @param type Type of the column.
  /// @param hidden If true, the column doesn't appear in the output of SELECT *
  /// FROM t query. Still, the column can be accessed by name: SELECT ...,
  /// foo,... FROM t.
  /// @param extraInfo What the connector says about the column's role beyond
  /// its name and type, in its own words, e.g. 'partition key'. Reported to a
  /// client as given.
  /// @param comment The column's description, as the catalog records it.
  /// Nullopt when the catalog holds none, which a client distinguishes from
  /// an empty one.
  Column(
      std::string name,
      velox::TypePtr type,
      bool hidden,
      bool includeInExplainIo = false,
      std::optional<std::string> extraInfo = std::nullopt,
      std::optional<std::string> comment = std::nullopt)
      : name_{std::move(name)},
        type_{std::move(type)},
        hidden_{hidden},
        includeInExplainIo_{includeInExplainIo},
        extraInfo_{std::move(extraInfo)},
        comment_{std::move(comment)},
        defaultValue_{velox::Variant::null(type_->kind())} {
    VELOX_CHECK_NOT_NULL(type_);
    VELOX_CHECK(!name_.empty());
  }

  /// Default value can be specified to be used for table write.
  Column(
      std::string name,
      velox::TypePtr type,
      bool hidden,
      velox::Variant defaultValue,
      bool includeInExplainIo = false,
      std::optional<std::string> extraInfo = std::nullopt,
      std::optional<std::string> comment = std::nullopt)
      : name_{std::move(name)},
        type_{std::move(type)},
        hidden_{hidden},
        includeInExplainIo_{includeInExplainIo},
        extraInfo_{std::move(extraInfo)},
        comment_{std::move(comment)},
        defaultValue_{std::move(defaultValue)} {
    VELOX_CHECK_NOT_NULL(type_);
    VELOX_CHECK(!name_.empty());
    VELOX_CHECK_EQ(type_->kind(), defaultValue_.kind());
  }

  const ColumnStatistics* stats() const {
    return latestStats_;
  }

  ColumnStatistics* mutableStats() {
    std::lock_guard<std::mutex> l(mutex_);
    if (!latestStats_) {
      allStats_.push_back(std::make_unique<ColumnStatistics>());
      latestStats_ = allStats_.back().get();
    }
    return latestStats_;
  }

  /// Sets statistics. May be called multiple times if table contents change.
  void setStats(std::unique_ptr<ColumnStatistics> stats) {
    std::lock_guard<std::mutex> l(mutex_);
    allStats_.push_back(std::move(stats));
    latestStats_ = allStats_.back().get();
  }

  const std::string& name() const {
    return name_;
  }

  const velox::TypePtr& type() const {
    return type_;
  }

  bool hidden() const {
    return hidden_;
  }

  const velox::Variant& defaultValue() const {
    return defaultValue_;
  }

  /// The column's description, as the catalog records it. std::nullopt when
  /// the catalog holds none.
  const std::optional<std::string>& comment() const {
    return comment_;
  }

  /// What the connector says about the column's role beyond its name and
  /// type, in its own words, e.g. 'partition key'. std::nullopt when it says
  /// nothing.
  const std::optional<std::string>& extraInfo() const {
    return extraInfo_;
  }

  /// Returns true if this column should appear in EXPLAIN IO output.
  /// Set by connectors for columns relevant to IO (e.g., partition columns).
  /// Only VARCHAR and integer types (TINYINT, SMALLINT, INTEGER, BIGINT) are
  /// supported.
  bool includeInExplainIo() const {
    return includeInExplainIo_;
  }

  /// Returns approximate number of distinct values. Returns 'defaultValue' if
  /// no information.
  int64_t approxNumDistinct(int64_t defaultValue = 1000) const {
    if (auto* s = stats()) {
      return s->numDistinct.value_or(defaultValue);
    }

    return defaultValue;
  }

 protected:
  const std::string name_;
  const velox::TypePtr type_;
  const bool hidden_;
  const bool includeInExplainIo_;
  const std::optional<std::string> extraInfo_;
  const std::optional<std::string> comment_;
  const velox::Variant defaultValue_;

  // The latest element added to 'allStats_'.
  velox::tsan_atomic<ColumnStatistics*> latestStats_{nullptr};

  // All statistics recorded for this column. Old values can be purged when the
  // containing Schema is not in use.
  std::vector<std::unique_ptr<ColumnStatistics>> allStats_;

 private:
  // Serializes changes to statistics.
  std::mutex mutex_;
};

class Table;

/// Represents sorting order. Duplicate of core::SortOrder.
struct SortOrder {
  bool isAscending{true};
  bool isNullsFirst{false};
};

/// Represents a partitioning function. Partitions can be copartitioned if the
/// types are compatible.
class PartitionType {
 public:
  virtual ~PartitionType() = default;

  /// Returns a PartitionType compatible with both 'this' and 'other', or
  /// nullptr if they are not compatible. Compatibility is not strict equality:
  /// for Hive, a table with 8 buckets is compatible with one bucketed 16 ways
  /// (same hash function); the result has 8 partitions. The returned value
  /// is always a freshly allocated owned shared_ptr.
  virtual std::shared_ptr<PartitionType> copartition(
      const PartitionType& other) const = 0;

  /// Returns a PartitionType compatible with this one but with at most
  /// 'maxPartitions' partitions. The returned partitioning groups together
  /// rows that this PartitionType would have placed in different partitions,
  /// so the resulting partition assignment is a coarsening of this one. The
  /// returned value is always a freshly allocated owned shared_ptr.
  virtual std::shared_ptr<PartitionType> scaleDown(
      int32_t maxPartitions) const = 0;

  /// Returns a factory that makes partition functions. The function takes a
  /// RowVector and calculates a partition number from the columns identified by
  /// 'channels'. If channels[i] == kConstantChannel then the corresponding
  /// element of 'constants' is used. 'isLocal' differentiates between remote
  /// and local exchange.
  virtual velox::core::PartitionFunctionSpecPtr makeSpec(
      const std::vector<velox::column_index_t>& channels,
      const std::vector<velox::VectorPtr>& constants,
      bool isLocal) const = 0;

  /// Number of partitions.
  virtual int32_t numPartitions() const = 0;

  /// Types of the keys the partition function reads, in order.
  virtual const std::vector<velox::TypePtr>& keyTypes() const = 0;

  /// Number of split groups. Splits produced under this partitioning carry
  /// groupIds in [0, numGroups()). May exceed numPartitions(): after
  /// scaleDown folds several buckets into one partition, each task processes
  /// multiple groups.
  virtual int32_t numGroups() const = 0;

  virtual std::string toString() const = 0;

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }
};

// TODO Move to velox/type/Subfield.h
using SubfieldPtr = std::shared_ptr<const velox::common::Subfield>;

struct SubfieldPtrHasher {
  size_t operator()(const SubfieldPtr& subfield) const {
    return subfield->hash();
  }
};

struct SubfieldPtrComparer {
  bool operator()(const SubfieldPtr& lhs, const SubfieldPtr& rhs) const {
    return *lhs == *rhs;
  }
};

/// Subfield and default value for use in pushing down a complex type cast into
/// a ColumnHandle.
struct TargetSubfield {
  SubfieldPtr target;
  velox::Variant defaultValue;
};

using SubfieldMapping = folly::F14FastMap<
    SubfieldPtr,
    TargetSubfield,
    SubfieldPtrHasher,
    SubfieldPtrComparer>;

/// A set of lookup keys. Lookup keys can be specified for supporting
/// connector types when creating a ConnectorReadHandle. The corresponding
/// DataSource will then be used with a lookup API. The keys should match a
/// prefix of lookupKeys() of the TableLayout when making a
/// ConnectorReadHandle. The leading keys are compared with equality. A
/// trailing key part may be compared with range constraints. The flags have the
/// same meaning as in common::BigintRange and related.
struct LookupKeys {
  /// Columns with equality constraints. Must be a prefix of the lookupKeys() in
  /// TableLayout.
  std::vector<std::string> equalityColumns;

  /// Column on which a range condition is applied in lookup. Must be the
  /// immediately following key in lookupKeys() order after the last column in
  /// 'equalities'. If 'equalities' is empty, 'rangeColumn' must be the first in
  /// lookupKeys() order.
  std::optional<std::string> rangeColumn;

  // True if the lookup has no lower bound for 'rangeColumn'.
  bool lowerUnbounded{true};

  /// True if the lookup specifies no upper bound for 'rangeColumn'.
  bool upperUnbounded{true};

  /// True if rangeColumn > range lookup lower bound.
  bool lowerExclusive{false};

  /// True if rangeColum < upper range lookup value.
  bool upperExclusive{false};

  /// True if matches for a range lookup should be returned in ascending order
  /// of the range column. Some lookup sources may support descending order.
  bool isAscending{true};
};

class DiscretePredicates {
 public:
  explicit DiscretePredicates(std::vector<const Column*> columns)
      : columns_(std::move(columns)) {
    VELOX_CHECK(!columns_.empty());
  }

  virtual ~DiscretePredicates() = default;

  const std::vector<const Column*>& columns() const {
    return columns_;
  }

  /// Returns the next batch of values. Returns empty vector if there are no
  /// more values. Each velox::Variant is of type 'row' and contains one value
  /// per column specified in the ctor in order.
  virtual std::vector<velox::Variant> next() = 0;

 private:
  const std::vector<const Column*> columns_;
};

/// Tells co_discretePredicates that the caller needs only the smallest or the
/// largest non-null value, as for a fold of min(ds) or max(ds).
enum class DiscreteValueExtreme { kMin, kMax };

AXIOM_DECLARE_ENUM_NAME(DiscreteValueExtreme);

/// Result of sampling a table layout. Both fields are non-negative and
/// numMatched <= numSampled. numSampled may be zero for empty tables; the
/// caller treats this as selectivity 1.0.
struct SampleResult {
  /// Number of rows sampled. Zero for empty tables.
  int64_t numSampled;

  /// Number of sampled rows matching the filters in 'readHandle'. At most
  /// numSampled.
  int64_t numMatched;
};

/// Result of estimating filtered table statistics from the connector.
struct FilteredTableStats {
  /// True only when metadata proves that the accepted filters match no rows.
  /// An estimated 'numRows' of zero does not establish this property.
  bool isKnownEmpty{false};

  /// Estimated row count after applying the filters the connector accepted into
  /// the read handle.
  uint64_t numRows{0};

  /// Estimated rows the scan reads in order to produce 'numRows'. A connector
  /// may eliminate rows two ways: without reading them, by resolving part of
  /// the accepted filters from metadata, and by evaluating the remaining
  /// filters on rows it has read. This is the count after the first and before
  /// the second, so it is at least 'numRows'. The two are equal when the
  /// connector discards nothing after reading: every row it reads is returned.
  /// A scan's work tracks the rows it reads rather than the rows it returns,
  /// which is what makes this the measure of how large a query is -- one
  /// returning a handful of rows may still read a great many. std::nullopt when
  /// the connector does not distinguish the two.
  ///
  /// For example, a Hive-style connector skips files whose path values fail the
  /// filter, then applies what remains to the rows it reads; 'numRawInputRows'
  /// is what those files hold.
  std::optional<uint64_t> numRawInputRows;

  /// Estimated size in bytes of a row the scan reads: the columns it produces
  /// and those only its filters read. std::nullopt when unknown.
  std::optional<float> numRawInputBytesPerRow;

  /// Estimated number of splits the scan produces. std::nullopt when unknown.
  std::optional<uint64_t> numSplits;

  /// Estimated stored (compressed) bytes the scan reads to examine
  /// `numRawInputRows` for the projected columns. Nullopt when unknown.
  std::optional<uint64_t> numRawInputStoredBytes;

  /// Estimated fraction of `numRawInputStoredBytes` not cached in memory and
  /// read from storage. Nullopt when unknown, which costs as all bytes.
  std::optional<float> storedBytesMissFraction;

  /// Cost, in optimizer cost units, of the physical read the connector chose
  /// for the scan when that read is not a sequential scan of `numRawInputRows`
  /// rows (for example, a secondary index range whose entries fetch rows by
  /// primary-key lookup). When set, overrides the sequential row and byte cost.
  std::optional<float> readCost;

  /// Per-column statistics corresponding 1:1 to the 'columns' parameter of
  /// co_estimateStats. Either empty (no column stats available) or has the
  /// same size as 'columns', in the same order.
  std::vector<ColumnStatistics> columnStats;
};

/// Folds, into 'stats', the selectivity and refined column statistics of
/// 'commonFilters' (single-column filters keyed by column name) and
/// 'remainingFilter' (a TypedExpr conjunction, may be null), as estimated by
/// 'estimator' over the base column statistics already in 'stats'. A no-op when
/// 'stats' has no column statistics. Shared by connectors that own their pushed
/// filters and derive a base estimate (row count + column stats) some other way
/// (e.g. partition metadata). 'columns' are the table's columns; their types
/// are authoritative (from the schema), so the estimator interprets each
/// statistics column's bounds and filter values as the right type.
void applyFilterEstimates(
    const folly::F14FastMap<std::string, const velox::common::Filter*>&
        commonFilters,
    const velox::core::TypedExprPtr& remainingFilter,
    const std::vector<const Column*>& columns,
    const FilterSelectivityEstimator& estimator,
    FilteredTableStats& stats);

/// One group of a metadata-derived count produced by co_metadataCounts. A
/// grouped count has one entry per distinct tuple of the grouping columns. A
/// connector should leave out a tuple without rows, such as an empty
/// partition's; the engine drops any it returns, as GROUP BY has no group
/// without rows. A global (ungrouped) count is a single entry with empty 'key',
/// with 'numRows' 0 when nothing matches. Counts may be estimates; see
/// co_metadataCounts.
struct MetadataCountGroup {
  /// Grouping-column values for this group, in the order of the
  /// 'groupingColumns' argument of co_metadataCounts. Empty for a global count.
  std::vector<velox::Variant> key;

  /// Number of rows in this group, derived from table metadata.
  int64_t numRows{0};

  /// Null count per requested column, 1:1 with the 'columns' argument of
  /// co_metadataCounts and in the same order. Empty when no columns were
  /// requested. Each entry must be in [0, numRows] -- even for an estimate, a
  /// column cannot have fewer than zero or more nulls than there are rows.
  std::vector<int64_t> numNulls;

  /// Verifies the group's invariants: numRows is non-negative and every
  /// numNulls entry is in [0, numRows]. The connector must guarantee this,
  /// including after rescaling an estimate.
  void checkConsistency() const;
};

/// Represents a physical manifestation of a table. A table that has multiple
/// sort orders, partitionings, indices, column groups, etc. has a separate
/// layout for each. The layout
/// represents data at rest. The ConnectorReadHandle represents the query's
/// constraints on the layout a scan or lookup is accessing.
class TableLayout {
 public:
  /// @param label Label for the layout, unique within the table.
  TableLayout(
      std::string label,
      const Table* table,
      velox::connector::Connector* connector,
      std::vector<const Column*> columns,
      std::vector<const Column*> partitionColumns,
      std::vector<const Column*> orderColumns,
      std::vector<SortOrder> sortOrder,
      std::vector<const Column*> lookupKeys,
      bool supportsScan);

  virtual ~TableLayout() = default;

  const std::string& label() const {
    return label_;
  }

  /// The Connector to use for generating ColumnHandles and TableHandles for
  /// operations against this layout.
  velox::connector::Connector* connector() const {
    return connector_;
  }

  const std::string& connectorId() const {
    return connector_->connectorId();
  }

  /// The containing Table.
  const Table& table() const {
    return *table_;
  }

  /// List of columns present in this layout.
  const std::vector<const Column*>& columns() const {
    return columns_;
  }

  /// Set of partitioning columns. The values in partitioning columns determine
  /// the location of the row. Joins on equality of partitioning columns are
  /// co-located.
  const std::vector<const Column*>& partitionColumns() const {
    return partitionColumns_;
  }

  /// Describes how the value in partitionColumns() determines a partition.
  /// The returned shared_ptr is owned by 'this'; callers may copy it to
  /// extend lifetime as needed. nullptr if 'partitionColumns_' is empty.
  virtual std::shared_ptr<const PartitionType> partitionType() const {
    VELOX_CHECK(partitionColumns_.empty());
    return nullptr;
  }

  /// Columns on which content is ordered within the range of rows covered by a
  /// Split.
  const std::vector<const Column*>& orderColumns() const {
    return orderColumns_;
  }

  /// Sorting order. Corresponds 1:1 to orderColumns().
  const std::vector<SortOrder>& sortOrder() const {
    return sortOrder_;
  }

  /// Set of columns that have discrete values that can be enumerated using
  /// 'co_discretePredicates' API.
  /// For example, Hive connector returns a list of partition keys.
  virtual std::span<const Column* const> discretePredicateColumns() const {
    return {};
  }

  /// Returns an iterator over the discrete values of the specified columns. The
  /// union of these values covers all rows the listing produces; each value
  /// corresponds to at least one row. If 'columns' doesn't contain all
  /// 'discretePredicateColumns', the results may contain duplicate values.
  ///
  /// The listing is restricted to the filters pushed into 'readHandle', which
  /// must constrain only 'discretePredicateColumns' -- the listing produces
  /// only those columns, so a filter on any other column is meaningless here
  /// and is rejected. Filters the connector could not push (e.g. those
  /// createReadHandle reports as rejected) are the caller's responsibility to
  /// apply over the returned values.
  ///
  /// @param session Connector session for the current query.
  /// @param columns A subset of 'discretePredicateColumns'. Must not be empty.
  /// Must not contain duplicates.
  /// @param readHandle Read handle carrying the pushed filters that
  /// restrict the listing (built via createReadHandle). Its filters must
  /// reference only 'discretePredicateColumns'.
  /// @param extreme If set, 'columns' has one column and the caller needs only
  /// the smallest or largest value that passes the filters in 'readHandle'.
  /// The listing may then hold just that value. A connector may ignore this
  /// and list everything.
  virtual folly::coro::Task<std::unique_ptr<DiscretePredicates>>
  co_discretePredicates(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] std::vector<const Column*> columns,
      [[maybe_unused]] ConnectorReadHandlePtr readHandle,
      [[maybe_unused]] std::optional<DiscreteValueExtreme> extreme) const {
    co_return nullptr;
  }

  /// Returns the key columns usable for index lookup. This is modeled
  /// separately from sortedness since some sorted files may not support lookup.
  /// An index lookup has 0 or more equalities followed by up to one range. The
  /// equalities need to be on contiguous, leading parts of the column list and
  /// the range must be on the next. This coresponds to a multipart key.
  const std::vector<const Column*>& lookupKeys() const {
    return lookupKeys_;
  }

  /// True if a full table scan is supported. Some lookup sources prohibit this.
  /// At the same time the dataset may be available in a scannable form in
  /// another layout.
  bool supportsScan() const {
    return supportsScan_;
  }

  /// True if this layout supports sampling for cardinality estimation. If
  /// false, the optimizer skips sampling and falls back to default estimates.
  virtual bool supportsSampling() const {
    return false;
  }

  /// True if a scan of this layout must run as a single task on the coordinator
  /// node, because the layout's data exists only there -- e.g. process-local
  /// system tables (active queries, session properties) or metadata tables read
  /// from a coordinator-only source. Default false: an ordinary layout scans in
  /// parallel on any worker.
  virtual bool runsOnCoordinator() const {
    return false;
  }

  /// The columns and their names as a RowType.
  const velox::RowTypePtr& rowType() const {
    return rowType_;
  }

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }

  /// Samples a fraction of rows and applies filters from 'readHandle'. Returns
  /// the number of rows sampled and the number matching the filters.
  virtual SampleResult sample(
      [[maybe_unused]] const ConnectorReadHandlePtr& readHandle) const {
    VELOX_UNSUPPORTED("Sampling is not supported for this layout");
  }

  /// Returns estimated statistics for a table scan whose accepted filters are
  /// carried in 'readHandle'. Connectors that have access to partition-level
  /// metadata (e.g., Hive Metastore) can resolve matching partitions and
  /// aggregate their stats without reading data.
  ///
  /// The connector estimates the effect of exactly the filters it accepted into
  /// the handle (createReadHandle is the single accept/reject point); the
  /// optimizer applies its own selectivity for the filters createReadHandle
  /// rejected. There is therefore no separate filter argument and no notion of
  /// rejected filters in the result.
  ///
  /// @param session Connector session for the current query.
  /// @param readHandle Read handle for the table; the connector reads its
  /// accepted filters from it in whatever representation it stored them.
  /// @param evaluator Query-configured evaluator for accepted expressions that
  /// the connector evaluates while collecting metadata.
  /// @param columns Names of table columns the optimizer is interested in.
  /// Column names correspond to actual table columns (not synthetic subfield
  /// projections). If the connector provides per-column statistics, it must
  /// return them for all requested columns in the same order (1:1), or
  /// return an empty columnStats vector if per-column stats are unavailable.
  /// @param estimator Optional shared helper for estimating filter selectivity
  /// and refined column statistics from column statistics. The connector may
  /// use it (via its TypedExpr or common::Filter entry point) or estimate with
  /// its own logic.
  ///
  /// The default implementation returns std::nullopt, meaning the connector
  /// does not support stats estimation. Connectors opt in by overriding. The
  /// optimizer then knows the row count of a scan without accepted filters
  /// from Table::numRows(), and of a scan with them not at all.
  virtual folly::coro::Task<std::optional<FilteredTableStats>> co_estimateStats(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] ConnectorReadHandlePtr readHandle,
      [[maybe_unused]] velox::core::ExpressionEvaluator& evaluator,
      [[maybe_unused]] std::vector<std::string> columns,
      [[maybe_unused]] const FilterSelectivityEstimator& estimator) const {
    co_return std::nullopt;
  }

  /// Returns per-group row counts, and per-column null counts, derived from
  /// table metadata, computed WITHOUT reading data. Backs aggregates whose
  /// result is a metadata-derived count rather than a live scan (see
  /// SpecialAggregateKind).
  ///
  /// The connector is responsible for producing a reasonable estimate that
  /// accounts for every filter pushed into 'readHandle' and groups by the
  /// requested columns. Accounting is all-or-nothing: a connector that cannot
  /// account for all pushed filters, or group by the requested columns, from
  /// metadata declines by returning std::nullopt. The counts themselves may be
  /// estimates rather than exact -- e.g. derived from a sampled subset of
  /// partitions and rescaled -- so the caller must treat the result as
  /// approximate.
  ///
  /// @param session Connector session for the current query.
  /// @param readHandle Read handle carrying the filters pushed via
  /// createReadHandle.
  /// @param evaluator Engine-owned evaluator configured for the current query.
  /// The connector may compile and evaluate read-handle predicates during
  /// this call and must not retain the evaluator.
  /// @param groupingColumns Names of columns to group the counts by, in
  /// output-key order. Empty requests a single global count. The connector
  /// returns std::nullopt if it cannot group by these columns from metadata
  /// (e.g. a grouping column is not a partition column).
  /// @param columns Names of columns for which per-group null counts are
  /// requested. Empty when only a row count is needed.
  ///
  /// @return One MetadataCountGroup per group (see MetadataCountGroup for which
  /// groups), or std::nullopt if the connector cannot answer from metadata. The
  /// default implementation returns std::nullopt.
  virtual folly::coro::Task<std::optional<std::vector<MetadataCountGroup>>>
  co_metadataCounts(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] ConnectorReadHandlePtr readHandle,
      [[maybe_unused]] velox::core::ExpressionEvaluator& evaluator,
      [[maybe_unused]] std::vector<std::string> groupingColumns,
      [[maybe_unused]] std::vector<std::string> columns) const {
    co_return std::nullopt;
  }

  /// Checks that 'index', a vector index of this layout's table, covers every
  /// partition of the table that the filters pushed into 'readHandle' select,
  /// and throws a user error naming a partition it does not cover. A partition
  /// is covered when the index's local-index table has it; a table without
  /// partition columns is covered when the local-index table has rows. The
  /// engine calls it when it plans a search through 'index'. A connector that
  /// supports vector indexes implements it.
  ///
  /// @param readHandle Read handle of this layout, carrying the search's
  /// partition filters (see createReadHandle).
  /// @param evaluator As for co_metadataCounts.
  virtual folly::coro::Task<void> co_checkVectorIndexCoverage(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] ConnectorReadHandlePtr readHandle,
      [[maybe_unused]] velox::core::ExpressionEvaluator& evaluator,
      [[maybe_unused]] VectorIndexPtr index) const {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement co_checkVectorIndexCoverage");
    co_return;
  }

  /// Return a column with the matching name. Returns nullptr if not found.
  const Column* FOLLY_NULLABLE findColumn(std::string_view name) const;

  /// Creates a ColumnHandle for 'columnName'. If the type is a complex type,
  /// 'subfields' specifies which subfields need to be retrievd. Empty
  /// 'subfields' means all are returned. If 'castToType' is present, this can
  /// be a type that the column can be cast to. The set of supported casts
  /// depends on the connector. In specific, a map may be cast to a struct. For
  /// casts between complex types, 'subfieldMapping' maps from the subfield in
  /// the data to the subfield in 'castToType'. The defaultValue is produced if
  /// the key Subfield does not occur in the data. Subfields of 'castToType'
  /// that are not covered by 'subfieldMapping' are set to null if 'castToType'
  /// is a struct and are absent if 'castToType' is a map. See implementing
  /// Connector for exact set of cast and subfield semantics.
  virtual velox::connector::ColumnHandlePtr createColumnHandle(
      const ConnectorSessionPtr& session,
      const std::string& columnName,
      std::vector<velox::common::Subfield> subfields = {},
      std::optional<velox::TypePtr> castToType = std::nullopt,
      SubfieldMapping subfieldMapping = {}) const = 0;

  /// Returns a ConnectorReadHandle for a scan or lookup of this layout. Its
  /// Velox handle, veloxHandle(), goes into the scan's plan node and
  /// reaches createDataSource; the handle itself stays with the caller for
  /// metadata and split calls. 'filters' are pushed down into the DataSource.
  /// 'filters' are expressions involving literals and columns of 'layout'. The
  /// indices (into 'filters') of the filters not supported by the target system
  /// are returned in 'rejectedFilterIndices'; the caller must apply filters[i]
  /// for each returned index i to the data returned by the DataSource. A
  /// rejected filter is thus always one of the input 'filters' verbatim, which
  /// lets the caller map it back to its own representation by position. If
  /// 'lookupKeys' is present, these must match the lookupKeys() in 'layout'. If
  /// 'dataColumns' is given, it must have all the existing columns and may
  /// additionally specify casting from maps to structs by giving a struct in
  /// the place of a map.
  ///
  /// 'columnHandles' has a handle for every column the scan reads, including
  /// columns only 'filters' read. The required subfields of each handle include
  /// the subfields 'filters' read from its column, so a connector may read only
  /// those subfields.
  ///
  /// 'tableReferenceId' identifies the table reference this handle is built
  /// for: one occurrence of a table in the planned query. A self-join reads
  /// two references. A connector can key per-reference query state by it:
  /// - Two table references planned on one 'session' never share an ID.
  /// - Several handles may carry one ID. They can differ in columns, filters
  ///   and lookup keys, and some feed only metadata calls.
  ///
  /// The optimizer normalizes 'filters' into a canonical form a connector may
  /// rely on:
  /// - A top-level conjunction is flattened: 'filters' holds one entry per
  ///   conjunct, with no nested AND.
  /// - A comparison against a constant is written column-first, e.g.
  ///   eq(column, constant). The column is always the first argument and the
  ///   constant the second, for eq, lt, lte, gt and gte. A connector never
  ///   sees the constant on the left (e.g. eq(constant, column)).
  /// - An IN list over constants is a single in() over the column and the
  ///   constant values, with duplicate values removed. A list that reduces to a
  ///   single value is folded to an equality, eq(column, value). The remaining
  ///   multi-value form may be encoded either as a constant array,
  ///   in(column, ARRAY[...]), or as variadic arguments, in(column, v1, v2,
  ///   ...). A connector should handle both forms.
  ///
  /// The optimizer may combine predicates on the same column, but 'filters'
  /// may still contain several predicates on one column. A connector must
  /// handle both forms.
  ///
  /// TODO: Unify the two IN encodings into the varargs form and remove the
  /// ARRAY encoding.
  virtual ConnectorReadHandlePtr createReadHandle(
      const ConnectorSessionPtr& session,
      int32_t tableReferenceId,
      std::vector<velox::connector::ColumnHandlePtr> columnHandles,
      velox::core::ExpressionEvaluator& evaluator,
      std::vector<velox::core::TypedExprPtr> filters,
      std::vector<int32_t>& rejectedFilterIndices,
      velox::RowTypePtr dataColumns = nullptr,
      std::optional<LookupKeys> lookupKeys = std::nullopt) const = 0;

 private:
  const std::string label_;
  const Table* table_;
  velox::connector::Connector* connector_;
  const std::vector<const Column*> columns_;
  const std::vector<const Column*> partitionColumns_;
  const std::vector<const Column*> orderColumns_;
  const std::vector<SortOrder> sortOrder_;
  const std::vector<const Column*> lookupKeys_;
  const bool supportsScan_;
  const velox::RowTypePtr rowType_;
};

/// Specifies what type of write is intended when initiating or concluding a
/// write operation.
enum class WriteKind {
  /// A write operation to a new table which does not yet exist in the
  /// connector. Covers both creation of an empty table and create as select
  /// operations.
  kCreate = 1,

  /// Rows are added and all columns must be specified for the TableWriter.
  /// Covers insert or any other operation which adds whole rows.
  kInsert = 2,

  /// Individual rows are deleted. Only the columns Table::rowIdColumns()
  /// names are passed to the TableWriter.
  kDelete = 3,

  /// Column values in individual rows are changed. The TableWriter
  /// gets first the columns Table::rowIdColumns() names and then new values
  /// for the columns being changed. The new values may overlap with the row
  /// id if the row id is a set of primary key columns.
  kUpdate = 4,

  /// Rows are added as with kInsert, to one of a vector index's storage tables
  /// as part of refreshing the index. Each partition the write produces
  /// replaces the table's existing rows in that partition.
  kVectorIndexRefresh = 5,
};

AXIOM_DECLARE_ENUM_NAME(WriteKind);

/// Number of rows a write added or removed. Empty when the connector cannot
/// count them, e.g. a delete it carries out by dropping partitions.
using RowsFuture = folly::SemiFuture<std::optional<int64_t>>;

/// Base class for table. This is used for name resolution. A TableLayout is
/// used for accessing physical organization like partitioning and sort order.
/// The Table object maintains ownership over the objects it contains, including
/// the TableLayout and Columns contained in the Table.
class Table : public std::enable_shared_from_this<Table> {
 public:
  /// @param columns List of all columns, including hidden. Column names must be
  /// non-empty and unique.
  /// @param comment The table's description. Nullopt when it has none.
  /// @param primaryKey The primary key's columns, each one of 'columns'. Empty
  /// when the table has no primary key.
  Table(
      SchemaTableName name,
      std::vector<std::unique_ptr<const Column>> columns,
      folly::F14FastMap<std::string, velox::Variant> options = {},
      std::optional<std::string> comment = std::nullopt,
      std::vector<std::string> primaryKey = {});

  /// Given table schema (a list of column names and types), creates a list
  /// 'Column' objects. Useful for connectors that do not use custom 'Column'
  /// objects and do not support hidden columns.
  static std::vector<std::unique_ptr<const Column>> makeColumns(
      const velox::RowTypePtr& rowType);

  virtual ~Table() = default;

  const SchemaTableName& name() const {
    return name_;
  }

  /// Returns all but hidden columns as RowType.
  const velox::RowTypePtr& type() const {
    return type_;
  }

  /// Returns all columns inluding hidden ones.
  const std::vector<const Column*>& allColumns() const {
    return columnPtrs_;
  }

  /// Returns the mapping of columns keyed on column names as abstract,
  /// non-owned columns. Implementations may have different Column
  /// implementations with different options, so we do not return the
  /// implementation's columns but an abstract form.
  const folly::F14FastMap<std::string, const Column*>& columnMap() const {
    return columnMap_;
  }

  const Column* FOLLY_NULLABLE findColumn(std::string_view name) const {
    const auto& map = columnMap();
    auto it = map.find(name);
    return it == map.end() ? nullptr : it->second;
  }

  /// Returns the table's layouts. There is at least one.
  virtual const std::vector<const TableLayout*>& layouts() const = 0;

  /// The layout that holds all of the table's columns, one of layouts(). Every
  /// other layout is an additional access path to the same rows, such as an
  /// index. Whether it supports scans or writes is up to the connector, as for
  /// any layout. Defaults to the table's only layout; a connector whose tables
  /// have several layouts overrides it.
  virtual const TableLayout* primaryLayout() const;

  /// The ID of the connector the table belongs to.
  const std::string& connectorId() const;

  /// Returns the table's vector indexes (see VectorIndex): metadata the
  /// connector records for the table. Defaults to none.
  virtual const std::vector<VectorIndexPtr>& vectorIndexes() const;

  /// Returns the vector index 'name' of this table (see vectorIndexes()), or
  /// nullptr if it has none of that name.
  VectorIndexPtr findVectorIndex(std::string_view name) const;

  /// Returns an estimate of the number of rows in 'this'. `nullopt`
  /// if the connector has no estimate; downstream cost-based decisions
  /// fall back to safe defaults rather than a fabricated value.
  virtual std::optional<uint64_t> numRows() const = 0;

  /// Returns the table properties specified at creation time (e.g. format,
  /// partitioned_by, bucket_count). Connectors must store all properties
  /// passed to createTable so they can be retrieved here. Values are Variant
  /// scalars (VARCHAR, BIGINT) or arrays of VARCHAR.
  virtual const folly::F14FastMap<std::string, velox::Variant>& options()
      const {
    return options_;
  }

  /// The table's description. Nullopt when it has none.
  const std::optional<std::string>& comment() const {
    return comment_;
  }

  /// The primary key's columns. No two rows of the table agree on them, with
  /// NULL equal to NULL, which the optimizer relies on. Empty when the table
  /// has no primary key.
  const std::vector<std::string>& primaryKey() const {
    return primaryKey_;
  }

  /// Returns this table's `includeInExplainIo` columns ordered finest- to
  /// coarsest-grained (e.g. an hourly ts before a daily ds). A best-effort
  /// estimate, not a guarantee, so a wrong order costs tightness, never
  /// correctness. Defaults to declaration order; connectors override to reflect
  /// their column granularity.
  virtual std::vector<std::string> ioColumnPriority() const;

  /// Returns the columns a row-level write of 'kind' reads from this table,
  /// beyond those its expressions name. Empty means the table does not support
  /// row-level writes of 'kind'.
  ///
  /// The plan produces these columns in this order.
  virtual std::vector<std::string> rowIdColumns(
      [[maybe_unused]] WriteKind kind) const {
    return {};
  }

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }

 private:
  const SchemaTableName name_;
  const velox::RowTypePtr type_;
  const std::vector<std::unique_ptr<const Column>> columns_;
  const std::vector<const Column*> columnPtrs_;
  const folly::F14FastMap<std::string, const Column*> columnMap_;
  const folly::F14FastMap<std::string, velox::Variant> options_;
  const std::optional<std::string> comment_;
  const std::vector<std::string> primaryKey_;
};

using TablePtr = std::shared_ptr<const Table>;

class View {
 public:
  View(SchemaTableName name, velox::RowTypePtr type, std::string text)
      : name_(std::move(name)), type_(std::move(type)), text_(std::move(text)) {
    VELOX_CHECK(!name_.schema.empty());
    VELOX_CHECK(!name_.table.empty());

    VELOX_CHECK_NOT_NULL(type_);
    VELOX_CHECK_GT(type_->size(), 0);

    VELOX_CHECK(!text_.empty());
  }

  const SchemaTableName& name() const {
    return name_;
  }

  /// Returns all columns as RowType.
  const velox::RowTypePtr& type() const {
    return type_;
  }

  const std::string& text() const {
    return text_;
  }

  virtual ~View() = default;

 private:
  const SchemaTableName name_;
  const velox::RowTypePtr type_;
  const std::string text_;
};

using ViewPtr = std::shared_ptr<const View>;

/// Contains the information needed to finish or abort CREATE or INSERT.
class ConnectorWriteHandle {
 public:
  /// Creates a write backed by a Velox table writer.
  ConnectorWriteHandle(
      velox::connector::ConnectorInsertTableHandlePtr veloxHandle,
      velox::RowTypePtr resultType)
      : veloxHandle_{std::move(veloxHandle)},
        resultType_{std::move(resultType)} {
    VELOX_CHECK_NOT_NULL(veloxHandle_);
    VELOX_CHECK_NOT_NULL(resultType_);
  }

  virtual ~ConnectorWriteHandle() = default;

  /// Handle passed to the Velox table writer.
  const velox::connector::ConnectorInsertTableHandlePtr& veloxHandle() const {
    return veloxHandle_;
  }

  /// Schema of each writer result passed to finishWrite.
  const velox::RowTypePtr& resultType() const {
    return resultType_;
  }

  /// Returns the column names to use as grouping keys for column statistics
  /// collection. Stats are aggregated per group and passed to finishWrite
  /// alongside a grouping keys RowVector. Returns empty if stats should not
  /// be grouped (e.g. unpartitioned tables produce a single set of stats).
  virtual const std::vector<std::string>& statsGroupingKeys() const {
    static const std::vector<std::string> kEmpty;
    return kEmpty;
  }

  /// Returns what the connector will do, for EXPLAIN.
  virtual std::string toString() const {
    return "carried out by the Velox writer";
  }

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }

 private:
  const velox::connector::ConnectorInsertTableHandlePtr veloxHandle_;
  const velox::RowTypePtr resultType_;
};

using ConnectorWriteHandlePtr = std::shared_ptr<ConnectorWriteHandle>;

/// Describes how rows must reach the Velox writer of a row-level DELETE:
/// distribution across writers and order within each. A metadata-only DELETE
/// has no writer.
///
/// Values have these invariants by construction:
/// - Computed columns have unique, non-empty names and non-null expressions.
/// - Shuffle keys and partition type are both present or both absent, and the
///   shuffle keys match the partition type's keys in number.
/// - Sort keys and sort orders have the same cardinality.
/// - Shuffle and sort key names are non-empty.
///
/// Example:
///   auto layout = DeleteLayout::rowLevel(
///       {{"bucket", bucketExpr}}, {"bucket"}, partitionType, {}, {});
class DeleteLayout final {
 public:
  /// A connector-defined writer column computed from the row-ID columns.
  struct ComputedColumn {
    /// Name of the computed output column.
    std::string name;

    /// Expression evaluated from the row-ID columns.
    velox::core::TypedExprPtr expr;
  };

  /// Creates a metadata-only layout with no writer requirements.
  static DeleteLayout metadata();

  /// Creates a row-level layout and validates its writer requirements.
  static DeleteLayout rowLevel(
      std::vector<ComputedColumn> computedColumns,
      std::vector<std::string> shuffleKeys,
      std::shared_ptr<const PartitionType> partitionType,
      std::vector<std::string> sortKeys,
      std::vector<SortOrder> sortOrders);

  /// True for a row-level DELETE, which runs a Velox writer; false for a
  /// metadata-only DELETE.
  bool hasWriter() const {
    return hasWriter_;
  }

  /// Columns appended after the row-ID columns. Expressions may read only
  /// row-ID columns.
  const std::vector<ComputedColumn>& computedColumns() const {
    return computedColumns_;
  }

  /// Names row-ID or computed fields used to distribute rows among writers.
  const std::vector<std::string>& shuffleKeys() const {
    return shuffleKeys_;
  }

  /// Supplies connector partitioning semantics for `shuffleKeys()`.
  const std::shared_ptr<const PartitionType>& partitionType() const {
    return partitionType_;
  }

  /// Names row-ID or computed fields used to order rows within each writer.
  const std::vector<std::string>& sortKeys() const {
    return sortKeys_;
  }

  /// Supplies direction and null placement corresponding to `sortKeys()`.
  const std::vector<SortOrder>& sortOrders() const {
    return sortOrders_;
  }

 private:
  DeleteLayout(
      bool hasWriter,
      std::vector<ComputedColumn> computedColumns,
      std::vector<std::string> shuffleKeys,
      std::shared_ptr<const PartitionType> partitionType,
      std::vector<std::string> sortKeys,
      std::vector<SortOrder> sortOrders)
      : hasWriter_{hasWriter},
        computedColumns_{std::move(computedColumns)},
        shuffleKeys_{std::move(shuffleKeys)},
        partitionType_{std::move(partitionType)},
        sortKeys_{std::move(sortKeys)},
        sortOrders_{std::move(sortOrders)} {}

  bool hasWriter_;
  std::vector<ComputedColumn> computedColumns_;
  std::vector<std::string> shuffleKeys_;
  std::shared_ptr<const PartitionType> partitionType_;
  std::vector<std::string> sortKeys_;
  std::vector<SortOrder> sortOrders_;
};

/// Owns the state needed to finish or abort DELETE.
///
/// Example:
///   auto handle =
///       std::make_shared<ConnectorDeleteHandle>(veloxHandle, resultType);
///
/// Invariants:
/// - Row-level DELETE: `veloxHandle()` and `resultType()` are non-null.
/// - Metadata-only DELETE: both are null.
class ConnectorDeleteHandle {
 public:
  /// Creates a handle for a row-level DELETE. `veloxHandle` configures the
  /// Velox writer; `resultType` is the schema of each writer result passed to
  /// `finishDelete`.
  ConnectorDeleteHandle(
      velox::connector::ConnectorInsertTableHandlePtr veloxHandle,
      velox::RowTypePtr resultType);

  virtual ~ConnectorDeleteHandle() = default;

  /// Returns the handle passed to the Velox writer.
  const velox::connector::ConnectorInsertTableHandlePtr& veloxHandle() const {
    return veloxHandle_;
  }

  /// Returns the schema of each writer result passed to `finishDelete`.
  const velox::RowTypePtr& resultType() const {
    return resultType_;
  }

  /// Describes the operation for EXPLAIN output.
  virtual std::string toString() const {
    return veloxHandle_ == nullptr ? "carried out by connector metadata"
                                   : "carried out by the Velox writer";
  }

  /// Returns this object as type 'T', or nullptr when the type differs.
  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws when the type differs.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }

 protected:
  // Creates a metadata-only handle.
  ConnectorDeleteHandle() = default;

 private:
  // Handle passed to the Velox writer.
  const velox::connector::ConnectorInsertTableHandlePtr veloxHandle_;
  // Schema of each writer result passed to `finishDelete`.
  const velox::RowTypePtr resultType_;
};

using ConnectorDeleteHandlePtr = std::shared_ptr<ConnectorDeleteHandle>;

/// Replaces one optimizer subtree with a scan of a connector-owned virtual
/// table. The table's visible columns must correspond positionally 1:1 with
/// `root` outputs and have equivalent types. Column names are ignored. The
/// table must have exactly one layout, which must use the connector that
/// accepted the root, support scans, and contain every visible column.
struct PushdownRoot {
  /// Non-owning pointer into the offered subtree. Valid until the
  /// `co_pushdown` task completes and must not be retained afterward.
  const optimizer::Node* root{nullptr};

  /// Shared ownership of the virtual table representing the pushed-down
  /// subtree. The optimizer retains it for the duration of optimization.
  TablePtr table;
};

/// One overload of a SQL-invoked function resolved from a connector, e.g. a
/// portable UDF from an external function registry. The caller inlines the body
/// at the call site (the connector does not parse it), so the function leaves
/// no call node in the plan.
struct SqlFunctionDefinition {
  /// Declared result type. Carried rather than derived from 'body' because it
  /// may be wider than the body's inferred type: the caller casts (widens) the
  /// resolved body to it. The defining connector guarantees the body type is
  /// coercible to this type.
  velox::TypePtr returnType;

  /// Formal argument names, positionally aligned with 'argumentTypes'. Bind
  /// the call's arguments to matching references inside 'body'.
  std::vector<std::string> argumentNames;

  /// Formal argument types. Used to select among overloads.
  std::vector<velox::TypePtr> argumentTypes;

  /// SQL expression over 'argumentNames', in the dialect of the defining
  /// connector. Each connector documents the single SQL dialect it supports;
  /// callers parse 'body' according to that documentation.
  std::string body;

  /// Whether a null in any argument forces a null result without evaluating the
  /// body (Velox's defaultNullBehavior; SQL's RETURNS NULL ON NULL INPUT).
  /// Carried explicitly because it cannot be recovered from 'body': it is a
  /// property of the definition that dictates how the body is embedded. When
  /// true, the caller guards the inlined body to yield null on a null argument.
  bool defaultNullBehavior{true};
};

using SqlFunctionDefinitionPtr = std::shared_ptr<const SqlFunctionDefinition>;

/// One parameter of a stored procedure.
struct ProcedureParameter {
  /// Parameter name, used to match named arguments at the call site.
  std::string name;

  /// Declared parameter type; supplied arguments are coerced to it.
  velox::TypePtr type;

  /// Default value for an optional parameter, substituted when its argument is
  /// omitted at the call site. Empty for a required parameter, which must be
  /// supplied. A parameter is optional iff it has a default; optional
  /// parameters must follow the required ones.
  std::optional<velox::Variant> defaultValue;
};

/// A stored procedure a connector exposes: a named, side-effecting operation.
/// Unlike a function, a procedure is not compiled into a plan and returns no
/// rows: the engine binds the call's arguments to the parameters and invokes
/// 'execute', which performs the connector-side side effect and either succeeds
/// or throws.
///
/// A procedure name is not overloaded: a connector exposes at most one
/// procedure per schema-qualified name. Parameter names must be unique and
/// non-empty.
struct Procedure {
  /// Formal parameters, in declared (positional) order.
  std::vector<ProcedureParameter> parameters;

  /// Runs the procedure. 'arguments' are the actual values in declared
  /// parameter order, coerced to the declared parameter types, with defaults
  /// filled in for omitted optional parameters. Async so the implementation can
  /// await connector I/O; the caller awaits (or blocks on) the returned task.
  std::function<folly::coro::Task<void>(
      const ConnectorSessionPtr& session,
      const std::vector<velox::Variant>& arguments)>
      execute;

  /// Validates the parameter list: names are non-empty and unique, and optional
  /// parameters (those with a default) follow all required ones. Names are
  /// compared as-is; dialect-specific matching (e.g. case-insensitivity) is the
  /// parser's concern. Throws on violation.
  void checkConsistency() const;
};

using ProcedurePtr = std::shared_ptr<const Procedure>;

/// Provides planning and lifecycle operations for one connector. One instance
/// serves all queries, so its methods may run concurrently; implementations
/// synchronize access to shared mutable state.
///
/// Example:
///   auto metadata = registry.get(connectorId);
///   auto table = metadata->findTable(tableName);
class ConnectorMetadata {
 public:
  /// Return the metadata for a given connector ID. Throws if not registered.
  [[deprecated("Use ConnectorMetadataRegistry::tryGet() instead.")]]
  static ConnectorMetadata* metadata(std::string_view connectorId);

  /// Return the metadata for a given connector ID, or nullptr if not
  /// registered.
  [[deprecated("Use ConnectorMetadataRegistry::tryGet() instead.")]]
  static ConnectorMetadata* FOLLY_NULLABLE
  tryMetadata(std::string_view connectorId);

  /// Register metadata for a connector ID.
  ///
  /// NOT THREADSAFE: If two processes register the same connector ID, one may
  /// raise a VeloxError.
  [[deprecated("Use ConnectorMetadataRegistry::global().insert() instead.")]]
  static void registerMetadata(
      std::string_view connectorId,
      std::shared_ptr<ConnectorMetadata> metadata);

  /// Unregister metadata for a connector ID.
  [[deprecated("Use ConnectorMetadataRegistry::global().erase() instead.")]]
  static void unregisterMetadata(std::string_view connectorId);

  /// Unregister all metadata.
  [[deprecated("Use ConnectorMetadataRegistry::global().clear() instead.")]]
  static void unregisterAllMetadata();

  /// Return all registered connector IDs.
  [[deprecated("Use ConnectorMetadataRegistry::allMetadataIds() instead.")]]
  static std::vector<std::string> allMetadataIds();

  virtual ~ConnectorMetadata() = default;

  /// Returns session properties used by this metadata implementation, if any.
  virtual const velox::config::ConfigProvider* configProvider() const {
    return nullptr;
  }

  /// Returns 'identifier', a schema, table or column name as a statement spells
  /// it, as this connector's catalog stores it. Callers pass every name through
  /// it before they look it up or store it. The default lowercases, so names
  /// match ignoring case; a connector whose names are case-sensitive overrides
  /// it.
  virtual std::string normalizeIdentifier(std::string_view identifier) const;

  /// Creates connector-defined state for this query, or nullptr when none is
  /// needed. Receives a session with all other fields initialized. Query state
  /// is unavailable during this call because this method creates it. The
  /// returned state owns everything it needs after this call returns. The
  /// engine can set the query kind and token provider after this call, so read
  /// them from the session on each use.
  ///
  /// Example:
  ///   std::unique_ptr<ConnectorQueryState> makeQueryState(
  ///       const ConnectorSession& session) const override {
  ///     return std::make_unique<CacheState>(session.queryId());
  ///   }
  virtual std::unique_ptr<ConnectorQueryState> makeQueryState(
      [[maybe_unused]] const ConnectorSession& session) const {
    return nullptr;
  }

  /// Return a TablePtr given the table name. The returned Table object is
  /// immutable. If updates to the Table object are required, the
  /// ConnectorMetadata is required to drop its reference to the existing Table
  /// and return a reference to a newly created Table object for subsequent
  /// calls to findTable. The ConnectorMetadata may drop its reference to the
  /// Table object at any time, and callers are required to retain a reference
  /// to the Table to prevent it from being reclaimed in the case of Table
  /// removal by the ConnectorMetadata.
  ///
  /// @return nullptr if table doesn't exist.
  virtual TablePtr findTable(const SchemaTableName& tableName) = 0;

  /// Returns the table as of its latest change, for a statement that modifies
  /// it or checks whether it exists before creating or dropping it. A
  /// connector that serves findTable from a cache or from replicas that trail
  /// writes overrides this to read the latest metadata, so the statement does
  /// not act on a table another statement has changed since.
  ///
  /// @return nullptr if table doesn't exist.
  virtual TablePtr findTableForWrite(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      const SchemaTableName& tableName) {
    return findTable(tableName);
  }

  /// Return a ViewPtr given the view name.
  ///
  /// @return nullptr if view doesn't exist.
  virtual ViewPtr findView([[maybe_unused]] const SchemaTableName& tableName) {
    return nullptr;
  }

  /// Finds a user-defined type by schema-qualified name. Connectors that serve
  /// user-defined types (e.g., enums from an external type registry) override
  /// this method.
  ///
  /// @return nullptr if the type is not found.
  virtual velox::TypePtr findType(
      [[maybe_unused]] const SchemaTypeName& typeName) {
    return nullptr;
  }

  /// Finds all overloads of a SQL-invoked function by schema-qualified name.
  /// Connectors that serve externally-defined SQL functions (e.g. portable
  /// UDFs from a function registry) override this. Callers select among the
  /// returned overloads by argument type and inline the chosen body.
  ///
  /// @return empty if the function is not found.
  virtual std::vector<SqlFunctionDefinitionPtr> findFunction(
      [[maybe_unused]] const SchemaFunctionName& functionName) {
    return {};
  }

  /// Resolves the stored procedure named by 'name'. Connectors that expose
  /// procedures override this. Procedure names are not overloaded, so at most
  /// one procedure is returned.
  ///
  /// @return nullptr if the procedure is not found.
  virtual ProcedurePtr findProcedure(
      [[maybe_unused]] const SchemaProcedureName& name) {
    return nullptr;
  }

  /// Returns true if this connector can replace optimizer subtrees.
  virtual bool isPushdownSupported() const {
    return false;
  }

  /// Returns distinct, non-nested roots within `offeredSubtree`
  /// that this connector will execute. The offered subtree is maximal, all of
  /// its tables use this connector, and calls may run concurrently. A table may
  /// be read by a Scan or inside an IndexLookupJoin. Roots cannot be scans or
  /// writes, and must not depend on unbound recursive state.
  /// Neither offered nor returned node pointers may be retained. `session`
  /// carries query identity and connector properties. Returns empty to decline
  /// pushdown. Called only when `isPushdownSupported()` returns true.
  virtual folly::coro::Task<std::vector<PushdownRoot>> co_pushdown(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] const optimizer::Node& offeredSubtree) const {
    co_return {};
  }

  /// Returns a SplitManager for split enumeration for TableLayouts accessed
  /// through 'this'.
  virtual ConnectorSplitManager* splitManager() = 0;

  /// Creates table 'tableName' as 'definition' declares. Checks that the
  /// connector creates tables and supports every part of 'definition' (see
  /// supportsCreateTable()), then calls co_doCreateTable.
  ///
  /// Any transaction semantics are connector-dependent, and 'session' may be
  /// null for connectors which do not require it. The table is not available
  /// via findTable until finishWrite completes, so callers call beginWrite and
  /// finishWrite with the returned table even when they add no data.
  ///
  /// When 'ifNotExists' is true and the table already exists, returns nullptr.
  /// When 'ifNotExists' is false and the table already exists, raises an
  /// error. When 'explain' is true, returns the table without creating it (see
  /// co_doCreateTable).
  folly::coro::Task<TablePtr> co_createTable(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      TableDefinition definition,
      bool ifNotExists,
      bool explain);

  /// Returns the parts of CREATE TABLE the connector stores beyond columns'
  /// names and types and table properties. Nullopt when it does not create
  /// tables, in which case it does not add columns either.
  virtual std::optional<TableDefinitionSupport> supportsCreateTable() const {
    return std::nullopt;
  }

  /// Creates 'tableName' with no rows and commits it: co_createTable, then an
  /// empty create write. Aborts the write if the commit fails. Returns nullptr
  /// if the table exists and 'ifNotExists' is true.
  folly::coro::Task<TablePtr> co_createEmptyTable(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      TableDefinition definition,
      bool ifNotExists);

  /// Begins the process of a write operation by creating an associated write
  /// handle. This handle must contain a valid physical insert handle for use
  /// with Velox TableWriter. To perform a write operation, first make a
  /// ConnectorSession in a connector dependent manner, then call beginWrite to
  /// generate the write handle. Insert data using the insert handle provided by
  /// the write handle and call finishWrite. Transaction semantics are
  /// connector-dependent, and ConnectorSession may be null for connectors which
  /// do not require it. The optimizer sends every row for a target partition to
  /// one writer, but does not sort INSERT rows. A connector that stores sorted
  /// data must configure its writer to sort according to the table layout.
  ///
  /// When 'explain' is true, the connector must build and return a valid
  /// ConnectorWriteHandle for plan display, but must leave nothing behind: no
  /// state allocated, reserved or recorded outside the handle, and nothing
  /// that needs cleanup. The handle's location is not read on this path.
  virtual ConnectorWriteHandlePtr beginWrite(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const TablePtr& table,
      [[maybe_unused]] WriteKind kind,
      [[maybe_unused]] bool explain) {
    VELOX_UNSUPPORTED();
  }

  /// Describes how to delete rows selected by 'readHandle'. 'exact' is true
  /// when the DELETE reads that scan directly, with no operator above it. This
  /// method must be side-effect-free: no handle exists yet to abort, so any
  /// connector state it allocated would leak. It fails when the connector
  /// cannot delete the selected rows. A metadata-only layout is valid only
  /// when 'exact' is true.
  virtual DeleteLayout deleteLayout(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorReadHandlePtr& readHandle,
      [[maybe_unused]] bool exact) {
    VELOX_UNSUPPORTED();
  }

  /// Begins a DELETE described by 'layout'. For a row-level layout, returns a
  /// handle whose `veloxHandle()` configures the Velox writer. For a
  /// metadata-only layout, returns a handle without one, and `finishDelete`
  /// removes the rows.
  ///
  /// When 'explain' is true, the side-effect restrictions of beginWrite apply.
  virtual ConnectorDeleteHandlePtr beginDelete(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorReadHandlePtr& readHandle,
      [[maybe_unused]] const DeleteLayout& layout,
      [[maybe_unused]] bool explain) {
    VELOX_UNSUPPORTED();
  }

  /// Finalizes the table write operation represented by the provided handle.
  /// Returns a future containing the number of rows written. Commits
  /// atomically: on failure, the table is as it was before the call, and the
  /// engine then calls abortWrite.
  ///
  /// @param session Connector session.
  /// @param handle Write handle returned by beginWrite.
  /// @param writeResults Result sets from the table writer fragments. Contains
  /// only data rows (row counts and file fragments). Stats rows are stripped
  /// by the runner before calling finishWrite.
  /// @param groupingKeys A RowVector with one row per stats group. Contains
  /// one column per grouping key from ConnectorWriteHandle::statsGroupingKeys,
  /// followed by a "$row_count" BIGINT column with the exact row count per
  /// group. nullptr when there are no grouping keys or no rows were written.
  /// @param groupStats Per-group column statistics. groupStats[i] contains
  /// per-column statistics for group i, aligned with rows in groupingKeys.
  /// Empty if no stats were collected. Each ColumnStatistics has a 'name'
  /// field identifying the table column it describes. Use
  /// Table::findColumn(stats.name) to match stats to columns.
  virtual RowsFuture finishWrite(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorWriteHandlePtr& handle,
      [[maybe_unused]] const std::vector<velox::RowVectorPtr>& writeResults,
      [[maybe_unused]] velox::RowVectorPtr groupingKeys,
      [[maybe_unused]] std::vector<std::vector<ColumnStatistics>> groupStats) {
    VELOX_UNSUPPORTED();
  }

  /// Finalizes a DELETE started by beginDelete and returns the number of rows
  /// removed. 'deleteResults' contains the results produced by row-level delete
  /// writers, or is empty when the connector performs a metadata-only delete.
  /// Commits atomically: on failure, the table is as it was before the call,
  /// and the engine then calls abortDelete.
  virtual RowsFuture finishDelete(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorDeleteHandlePtr& handle,
      [[maybe_unused]] const std::vector<velox::RowVectorPtr>& deleteResults) {
    VELOX_UNSUPPORTED();
  }

  /// Aborts an abandoned or failed write operation, including one whose
  /// finishWrite failed. Since finishWrite is atomic, the abort undoes only
  /// what beginWrite and the writers did. Abort is not guaranteed to run in
  /// all failure cases. After abort
  /// is triggered for the write operation represented by ConnectorWriteHandle,
  /// this handle can no longer be used to commit a write operation with
  /// finishWrite. If this function is not implemented by a connector, abort
  /// will be a no-op. If the abort is a synchronous operation, the connector
  /// should perform the abort and return an already-fulfilled future.
  virtual velox::ContinueFuture abortWrite(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorWriteHandlePtr& handle) noexcept {
    return {};
  }

  /// Aborts an abandoned or failed DELETE, including one whose finishDelete
  /// failed. Since finishDelete is atomic, the abort undoes only what
  /// beginDelete and the writers did. If not implemented, abort is a no-op.
  virtual velox::ContinueFuture abortDelete(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const ConnectorDeleteHandlePtr& handle) noexcept {
    return {};
  }

  /// Drops a table with the specified name. If table doesn't exist and
  /// 'ifExists' is false, raises an error. Otherwise, returns true if table
  /// was dropped and false if table didn't exist.
  ///
  /// When 'explain' is true, the connector must perform the same existence
  /// check (respecting 'ifExists') but must not drop the table.
  virtual bool dropTable(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const SchemaTableName& tableName,
      [[maybe_unused]] bool ifExists,
      [[maybe_unused]] bool explain) {
    VELOX_UNSUPPORTED();
  }

  /// Adds a vector index to the table 'tableName', as 'definition' declares it
  /// (see VectorIndex), with its storage tables. Checks that the connector
  /// supports vector indexes (see TableDefinitionSupport::check()) and the
  /// definition against the table:
  ///   - 'definition.column' is an ARRAY(REAL) column of the table.
  ///   - The key is columns of the table. Without KEY, it is the table's
  ///     primary key; with KEY, it must be the primary key of a table that has
  ///     one, and is required for a table that has none. A key of more than
  ///     one column, or of another type than BIGINT, is not supported yet.
  ///   - The properties include the index's own (see
  ///     VectorIndexProperties::extract()).
  /// Then calls co_doAddVectorIndex with the index resolved against the table
  /// (see ResolvedVectorIndex).
  ///
  /// Outcomes:
  ///   - Table missing, ifTableExists=false: throws "table missing".
  ///   - Table missing, ifTableExists=true:  returns std::nullopt (no-op).
  ///   - Index missing, any flags:           adds the index, returns true.
  ///   - Index exists, ifNotExists=false:    throws "index exists".
  ///   - Index exists, ifNotExists=true:     returns false (no-op).
  ///
  /// When 'explain' is true, the connector performs the same checks but adds
  /// nothing.
  folly::coro::Task<std::optional<bool>> co_addVectorIndex(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      VectorIndexDefinition definition,
      bool ifTableExists,
      bool ifNotExists,
      bool explain);

  /// Drops the vector index 'name' of the table 'tableName' with its storage
  /// tables: checks that the table exists, then calls doDropVectorIndex, which
  /// checks whether the index exists as part of dropping it. Outcomes are as
  /// for co_addVectorIndex: std::nullopt for a missing table with
  /// 'ifTableExists', false for a missing index with 'ifExists', true when the
  /// index is dropped, and an error otherwise. When 'explain' is true,
  /// performs the same checks but drops nothing.
  std::optional<bool> dropVectorIndex(
      const ConnectorSessionPtr& session,
      const SchemaTableName& tableName,
      std::string_view name,
      bool ifTableExists,
      bool ifExists,
      bool explain);

  /// Begins a write into 'index': an insert of codecs into its codec table,
  /// then an insert of local indexes into its index table, both with the
  /// write's codec id, which the connector generates. Each insert commits on
  /// its own; the engine ends the write with co_finishVectorIndexWrite, or with
  /// co_abortVectorIndexWrite on failure. A write the engine never ends, e.g.
  /// because the coordinator failed, leaves only states a search tolerates: a
  /// codec no index row names is unused, and every index row names its codec.
  /// The next write of those partitions drops such codecs. Returns the write's
  /// handle, which carries its codec id.
  virtual folly::coro::Task<VectorIndexWriteHandlePtr> co_beginVectorIndexWrite(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] VectorIndexPtr index) {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement co_beginVectorIndexWrite");
    co_return nullptr;
  }

  /// Finishes the write of 'handle' after both of its inserts committed. In the
  /// partitions the write wrote, drops the codecs no index row names. Returns
  /// the number of embeddings the write wrote. Reads no data, only what the
  /// inserts recorded.
  virtual folly::coro::Task<int64_t> co_finishVectorIndexWrite(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] VectorIndexWriteHandlePtr handle) {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement co_finishVectorIndexWrite");
    co_return 0;
  }

  /// Aborts the write of 'handle': drops its codecs that no index row names.
  virtual folly::coro::Task<void> co_abortVectorIndexWrite(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] VectorIndexWriteHandlePtr handle) {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement co_abortVectorIndexWrite");
    co_return;
  }

  /// Adds 'column' to an existing table. Checks that the connector creates
  /// tables and supports every part of 'column' (see supportsCreateTable()),
  /// then calls co_doAddColumn.
  ///
  /// Outcomes (combinations of inputs and table state):
  ///   - Table missing, ifTableExists=false: throws "table missing".
  ///   - Table missing, ifTableExists=true:  returns std::nullopt (no-op).
  ///   - Column missing, any flags:          adds column, returns true.
  ///   - Column exists, ifNotExists=false:   throws "column exists".
  ///   - Column exists, ifNotExists=true:    returns false (no-op).
  ///
  /// When 'explain' is true, the connector must perform the same validation
  /// checks and return the same value (or throw the same user error) as a
  /// real call, but must not write to disk or mutate in-memory state. No
  /// cleanup is needed after an explain call.
  ///
  /// Returns:
  ///   - std::nullopt: table did not exist and 'ifTableExists' is true.
  ///   - true:         column was added (or would be added when 'explain' is
  ///                   true).
  ///   - false:        column already existed and 'ifNotExists' is true.
  folly::coro::Task<std::optional<bool>> co_addColumn(
      ConnectorSessionPtr session,
      SchemaTableName tableName,
      ColumnDefinition column,
      bool ifTableExists,
      bool ifNotExists,
      bool explain);

  /// Returns the list of schema names available in this connector. Some
  /// connectors may return only a representative subset of schemas (e.g.,
  /// TPC-H returns a fixed list of scale-factor schemas). Use schemaExists()
  /// to check whether a specific schema exists.
  virtual std::vector<std::string> listSchemaNames(
      const ConnectorSessionPtr& session) = 0;

  /// Returns true if the specified schema exists. This may accept schemas
  /// not listed by listSchemaNames() (e.g., TPC-H accepts any valid
  /// scale-factor schema like "sf42").
  virtual bool schemaExists(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) = 0;

  /// Returns whether this connector supports listing table names.
  virtual bool listTableNamesSupported() const {
    return true;
  }

  /// Returns table names in the given schema. Results are not guaranteed to be
  /// in any particular order.
  virtual std::vector<std::string> listTableNames(
      const ConnectorSessionPtr& session,
      const std::string& schemaName) = 0;

  /// Creates a schema with the given name and properties. If 'ifNotExists' is
  /// true, succeeds silently when the schema already exists. Otherwise, raises
  /// a user error if the schema already exists.
  virtual void createSchema(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const std::string& schemaName,
      [[maybe_unused]] bool ifNotExists,
      [[maybe_unused]] const folly::F14FastMap<std::string, velox::Variant>&
          properties) {
    VELOX_UNSUPPORTED();
  }

  /// Drops a schema with the given name. If 'ifExists' is true, succeeds
  /// silently when the schema does not exist. Otherwise, raises a user error
  /// if the schema does not exist.
  virtual void dropSchema(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const std::string& schemaName,
      [[maybe_unused]] bool ifExists) {
    VELOX_UNSUPPORTED();
  }

  template <typename T>
  const T* as() const {
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    return velox::checkedPointerCast<const T>(this);
  }

 protected:
  /// Creates 'tableName' as co_createTable describes. 'definition' holds only
  /// parts supportsCreateTable() includes, and no vector indexes:
  /// 'vectorIndexes' are the indexes it declared, resolved against its
  /// columns. All table properties must be understood by the connector. When
  /// 'explain' is true, interprets the properties and returns a valid Table
  /// with correct layout metadata, but creates no directories, writes no files
  /// and registers nothing, so no cleanup is needed. A connector that sets
  /// supportsCreateTable() implements it.
  virtual folly::coro::Task<TablePtr> co_doCreateTable(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] SchemaTableName tableName,
      [[maybe_unused]] TableDefinition definition,
      [[maybe_unused]] std::vector<ResolvedVectorIndex> vectorIndexes,
      [[maybe_unused]] bool ifNotExists,
      [[maybe_unused]] bool explain) {
    VELOX_FAIL(
        "A connector that creates tables must implement co_doCreateTable");
    co_return nullptr;
  }

  /// Adds 'column' as co_addColumn describes. 'column' holds only parts
  /// supportsCreateTable() includes.
  virtual folly::coro::Task<std::optional<bool>> co_doAddColumn(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] SchemaTableName tableName,
      [[maybe_unused]] ColumnDefinition column,
      [[maybe_unused]] bool ifTableExists,
      [[maybe_unused]] bool ifNotExists,
      [[maybe_unused]] bool explain) {
    VELOX_UNSUPPORTED("Connector does not support ADD COLUMN");
    co_return std::nullopt;
  }

  /// Adds 'index' to 'table' as co_addVectorIndex describes. A connector whose
  /// supportsCreateTable() includes vector indexes implements it.
  virtual folly::coro::Task<bool> co_doAddVectorIndex(
      [[maybe_unused]] ConnectorSessionPtr session,
      [[maybe_unused]] TablePtr table,
      [[maybe_unused]] ResolvedVectorIndex index,
      [[maybe_unused]] bool ifNotExists,
      [[maybe_unused]] bool explain) {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement co_doAddVectorIndex");
    co_return false;
  }

  /// Drops the index 'name' of 'table' with its storage tables, as
  /// dropVectorIndex describes. Checks whether 'table' has the index as part
  /// of dropping it: returns false if it has none and 'ifExists', fails if it
  /// has none otherwise, and returns true when it drops the index. When
  /// 'explain' is true, performs the same checks but drops nothing. A
  /// connector whose supportsCreateTable() includes vector indexes implements
  /// it.
  virtual bool doDropVectorIndex(
      [[maybe_unused]] const ConnectorSessionPtr& session,
      [[maybe_unused]] const TablePtr& table,
      [[maybe_unused]] std::string_view name,
      [[maybe_unused]] bool ifExists,
      [[maybe_unused]] bool explain) {
    VELOX_FAIL(
        "A connector that supports vector indexes must implement doDropVectorIndex");
  }
};

} // namespace facebook::axiom::connector

AXIOM_ENUM_FORMATTER(facebook::axiom::connector::WriteKind);

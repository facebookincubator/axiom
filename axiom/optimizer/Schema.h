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

#include <folly/CppAttributes.h>
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/optimizer/PlanObject.h"

/// Schema representation for use in query planning. All objects are
/// arena allocated for the duration of planning the query. We do
/// not expect to keep a full schema in memory, rather we expect to
/// instantiate the relevant schema objects based on the query. The
/// arena for these can be different from that for the PlanObjects,
/// though, so that a schema cache can have its own lifetime.
namespace facebook::axiom::optimizer {

template <typename T>
using NameMap = QGF14FastMap<Name, T>;

using VariantCP = const velox::Variant*;

/// Represents constraints on a column value or intermediate result.
// TODO: Refactor to separate schema facts from statistical estimates:
//   struct Value {
//     TypeCP type;
//     bool nullable{false};  // schema fact
//     struct Estimates {
//       std::optional<float> cardinality;
//       std::optional<float> nullFraction;
//       std::optional<float> trueFraction;
//       VariantCP min{nullptr};
//       VariantCP max{nullptr};
//     } estimates;
//   };
struct Value {
  /// Constructs a Value with the given type and NDV (nullopt = unknown).
  Value(TypeCP type, std::optional<float> cardinality)
      : type{type}, cardinality{cardinality} {}

  /// Constructs a Value with unknown cardinality (no NDV statistic available).
  explicit Value(TypeCP type) : type{type} {}

  /// Default copy constructor.
  Value(const Value&) = default;

  /// Assignment operator that checks type equality and assigns other members.
  Value& operator=(const Value& other);

  /// Builds a Value from a connector column's statistics for a column of
  /// 'type'. Interns the min/max bounds into the query context and clamps the
  /// distinct count to the type's domain. The connector must supply min/max
  /// whose Variant kind matches 'type'; a mismatch is a contract violation and
  /// fails loudly.
  static Value fromColumnStatistics(
      TypeCP type,
      const connector::ColumnStatistics& stats);

  /// Returns the average byte size of a value when it occurs as an intermediate
  /// result without dictionary or other encoding.
  float byteSize() const;

  /// Returns the statistics of child 'index' of 'type' (see 'children'), or
  /// nullptr when unknown.
  const Value* child(uint32_t index) const;

  /// Returns the statistics of field 'index' of a row: the field's child
  /// statistics where known. The row's NDV bounds the field's, since equal rows
  /// have equal fields.
  Value field(uint32_t index) const;

  /// Returns 'children' for a value of 'type' whose child i has the statistics
  /// '*children[i]', or nullptr where unknown. Copies them into the query
  /// arena.
  static const Value* const* makeChildren(
      TypeCP type,
      std::span<const Value* const> children);

  /// Returns 'children' for a value of 'type' whose child i has the statistics
  /// 'children[i]'. Copies them into the query arena.
  static const Value* const* makeChildren(
      TypeCP type,
      std::span<const Value> children);

  /// Returns a string representation of this Value.
  std::string toString() const;

  TypeCP type;

  /// Minimum and maximum values. Applies to primitive types; not set for
  /// complex types.
  /// nullptr means no bound known. Otherwise points to a Variant with an
  /// actual value — never a null-valued Variant, since NULL is not a value
  /// that bounds a range.
  VariantCP min{nullptr};
  VariantCP max{nullptr};

  /// Count of distinct non-null values. Is not exact and is used for estimating
  /// cardinalities of group bys or joins. nullopt means the NDV is unknown (no
  /// statistic available); callers must not silently treat unknown as a value.
  std::optional<float> cardinality;

  /// Estimate of true fraction for booleans. 0 means always false. This is an
  /// estimate and 1 or 0 do not allow pruning dependent code paths. nullopt
  /// means the true fraction is unknown.
  std::optional<float> trueFraction;

  /// 0 means no nulls, 0.5 means half are null. nullopt means the null fraction
  /// is unknown.
  std::optional<float> nullFraction;

  /// Average size of a variable-width value per row in bytes, including nested
  /// children. nullopt when unknown and for fixed-width types.
  std::optional<float> avgSizeInBytes;

  /// True if nulls may occur. 'false' means that plans that allow no nulls may
  /// be generated.
  bool nullable{true};

  /// Statistics of the children of an array, map or row, laid out as
  /// connector::ColumnStatistics::children: an array's elements, a map's keys
  /// and values, a row's fields, one per child of 'type'. nullptr when no child
  /// is known; an entry is nullptr when that child is unknown. Allocated in the
  /// query arena and immutable, so copies of this Value share them.
  const Value* const* children{nullptr};
};

/// Describes order in an order by or index.
enum class OrderType {
  kAscNullsFirst,
  kAscNullsLast,
  kDescNullsFirst,
  kDescNullsLast
};

AXIOM_DECLARE_ENUM_NAME(OrderType);

using OrderTypeVector = QGVector<OrderType>;

/// Describes how a table layout's rows are partitioned across tasks.
struct Distribution {
  Distribution(ExprVector partitionKeys, int32_t numKeysUnique)
      : partitionKeys_{std::move(partitionKeys)},
        numKeysUnique_{numKeysUnique} {}

  const ExprVector& partitionKeys() const {
    return partitionKeys_;
  }

  int32_t numKeysUnique() const {
    return numKeysUnique_;
  }

 private:
  // Partitioning columns. The values of these columns determine which
  // partition contains any given row.
  ExprVector partitionKeys_;

  // Number of leading columns of the column group that uniquely identify a
  // row. 0 if there is no uniqueness.
  int32_t numKeysUnique_{0};
};

struct SchemaTable;
using SchemaTableCP = const SchemaTable*;

/// Represents a stored collection of rows with part of or all columns of a
/// table. A ColumnGroup may have a uniqueness constraint over its leading
/// columns and a partitioning, plus a set of payload columns. An index is a
/// ColumnGroup that may not have all columns but is organized to facilitate
/// retrieval. We use the name index for ColumnGroup when using it for lookup.
struct ColumnGroup {
  ColumnGroup(
      const SchemaTable& table,
      const connector::TableLayout& layout,
      Distribution distribution,
      ColumnVector columns)
      : table{&table},
        layout{&layout},
        distribution{std::move(distribution)},
        columns{std::move(columns)} {}

  SchemaTableCP table;
  const connector::TableLayout* layout;
  const Distribution distribution;
  const ColumnVector columns;
};

using ColumnGroupCP = const ColumnGroup*;

/// A table in a schema. The table may have multiple differently ordered and
/// partitioned physical representations (ColumnGroups). Not all ColumnGroups
/// (aka indices) need to contain all columns.
struct SchemaTable {
  /// Builds a table whose metadata and execution connector IDs are the same.
  explicit SchemaTable(const connector::Table& connectorTable);

  /// Builds a table resolved through `metadataId`.
  SchemaTable(
      const connector::Table& connectorTable,
      std::string_view metadataId);

  ColumnGroupCP addIndex(
      const connector::TableLayout& layout,
      Distribution distribution,
      ColumnVector columns);

  ColumnCP findColumn(Name name) const;

  const SchemaTableName& name() const {
    return connectorTable->name();
  }

  /// Returns the execution connector ID used by this table's layouts.
  const std::string& connectorId() const {
    return connectorTable->connectorId();
  }

  /// Returns the column group of the connector table's primary layout (see
  /// connector::Table::primaryLayout()).
  ColumnGroupCP primaryColumnGroup() const;

  /// Returns the metadata registry ID used to resolve this table.
  std::string_view metadataId() const {
    return metadataId_;
  }

  /// Table description from external schema.
  /// This is the source-dependent representation from which 'this' was created.
  const connector::Table* const connectorTable;

  const std::optional<float> cardinality;

  /// Maps column name to schema column.
  NameMap<ColumnCP> columns;

  /// All indices. Must contain at least one.
  QGVector<ColumnGroupCP> columnGroups;

 private:
  // Registry key that resolved this table's metadata.
  const Name metadataId_;
};

/// Represents a collection of tables. Normally filled in ad hoc given
/// the set of tables referenced by a query. The lifetime is a single
/// optimization run. The owned objects are from the optimizer
/// arena. Schema is owned by the application and is not from the
/// optimization arena.  Objects of different catalogs/schemas get
/// added to 'this' on first use. The Schema feeds from a
/// SchemaResolver which interfaces to a local/remote metadata
/// repository.
class Schema {
 public:
  /// Constructs a Schema for producing executable plans, backed by 'source'.
  /// Records table-lookup timings.
  Schema(
      const connector::SchemaResolver& source,
      velox::BaseRuntimeStatWriter& statsWriter)
      : source_{&source}, statsWriter_{statsWriter} {}

  /// Returns the table with 'name' or nullptr if not found, using
  /// the connector specified by connectorId to perform table lookups.
  /// An error is thrown if no connector with the specified ID exists.
  SchemaTableCP FOLLY_NULLABLE findTable(
      std::string_view connectorId,
      const SchemaTableName& tableName) const;

  /// Wraps 'connectorTable' as a `SchemaTable` and takes ownership.
  /// Bypasses the schema resolver. Pulls per-column stats from
  /// `connectorTable`'s metadata, and builds one ColumnGroup per
  /// `connectorTable->layouts()` entry, honouring any partition / order
  /// columns.
  SchemaTableCP adoptConnectorTable(connector::TablePtr connectorTable) const;

 private:
  // Builds a `SchemaTable` from `connectorTable` without taking
  // ownership. Caller retains `connectorTable` for the lifetime of
  // the returned `SchemaTable`.
  SchemaTableCP buildSchemaTable(
      const connector::Table& connectorTable,
      std::string_view metadataId) const;

  struct Table {
    connector::TablePtr connectorTable;
    SchemaTableCP schemaTable{nullptr};
  };

  // This map from connector ID to map of tables in that connector.
  // In the tables map, the key is the SchemaTableName and the value is
  // schema table (optimizer object) and connector table (connector object).
  using TableMap = folly::F14FastMap<SchemaTableName, Table>;
  using ConnectorMap = folly::F14FastMap<std::string_view, TableMap>;

  const connector::SchemaResolver* source_;
  velox::BaseRuntimeStatWriter& statsWriter_;
  mutable ConnectorMap connectorTables_;
  // Holds `connector::Table`s whose ownership is given directly to
  // the Schema rather than resolved through the source. Keeps them
  // alive for the `SchemaTable`s that hold raw pointers into them.
  mutable std::vector<connector::TablePtr> adoptedConnectorTables_;
};

} // namespace facebook::axiom::optimizer

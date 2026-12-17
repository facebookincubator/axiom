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

#include "axiom/optimizer/Schema.h"

#include <fmt/format.h>
#include "axiom/optimizer/Cost.h"
#include "axiom/optimizer/Filters.h"
#include "axiom/optimizer/OptimizerMetrics.h"
#include "axiom/optimizer/PlanUtils.h"
#include "velox/connectors/ConnectorRegistry.h"

#include <algorithm>
#include <cmath>
#include <numbers>

namespace facebook::axiom::optimizer {

namespace {
const auto& distributionKindNames() {
  static const folly::F14FastMap<Distribution::Kind, std::string_view> kNames =
      {
          {Distribution::Kind::kUnspecified, "UNSPECIFIED"},
          {Distribution::Kind::kPartitioned, "PARTITIONED"},
          {Distribution::Kind::kGather, "GATHER"},
          {Distribution::Kind::kBroadcast, "BROADCAST"},
          {Distribution::Kind::kArbitrary, "ARBITRARY"},
      };
  return kNames;
}
} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(Distribution, Kind, distributionKindNames);

namespace {
const auto& orderTypeNames() {
  static const folly::F14FastMap<OrderType, std::string_view> kNames = {
      {OrderType::kAscNullsFirst, "ASC NULLS FIRST"},
      {OrderType::kAscNullsLast, "ASC NULLS LAST"},
      {OrderType::kDescNullsFirst, "DESC NULLS FIRST"},
      {OrderType::kDescNullsLast, "DESC NULLS LAST"},
  };
  return kNames;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(OrderType, orderTypeNames);

Value& Value::operator=(const Value& other) {
  VELOX_CHECK(
      type == other.type,
      "Cannot assign Value with different type: {} vs {}",
      (type ? type->toString() : "null"),
      (other.type ? other.type->toString() : "null"));
  min = other.min;
  max = other.max;
  cardinality = other.cardinality;
  trueFraction = other.trueFraction;
  nullFraction = other.nullFraction;
  avgSizeInBytes = other.avgSizeInBytes;
  nullable = other.nullable;
  children = other.children;
  return *this;
}

const Value* Value::child(uint32_t index) const {
  VELOX_CHECK_LT(index, type->size());
  return children != nullptr ? children[index] : nullptr;
}

Value Value::field(uint32_t index) const {
  VELOX_CHECK(type->isRow());
  const Value* known = child(index);
  Value result = known != nullptr ? *known : Value(type->childAt(index).get());
  if (!result.cardinality.has_value()) {
    result.cardinality = cardinality;
  } else if (cardinality.has_value()) {
    result.cardinality = std::min(*result.cardinality, *cardinality);
  }
  return result;
}

// static
const Value* const* Value::makeChildren(
    TypeCP type,
    std::span<const Value* const> children) {
  VELOX_CHECK_EQ(children.size(), type->size());
  if (std::ranges::none_of(
          children, [](const Value* child) { return child != nullptr; })) {
    return nullptr;
  }
  auto** result = reinterpret_cast<const Value**>(
      queryCtx()->allocate(children.size() * sizeof(const Value*)));
  for (size_t i = 0; i < children.size(); ++i) {
    result[i] = children[i] == nullptr
        ? nullptr
        : new (queryCtx()->allocate(sizeof(Value))) Value(*children[i]);
  }
  return result;
}

// static
const Value* const* Value::makeChildren(
    TypeCP type,
    std::span<const Value> children) {
  std::vector<const Value*> pointers;
  pointers.reserve(children.size());
  for (const Value& child : children) {
    pointers.push_back(&child);
  }
  return makeChildren(type, pointers);
}

float Value::byteSize() const {
  if (type->isFixedWidth()) {
    return static_cast<float>(type->cppSizeInBytes());
  }
  // Assumed size of a variable-width value the connector reports no size for.
  constexpr float kDefaultVariableWidthSize{16};
  return avgSizeInBytes.value_or(kDefaultVariableWidthSize);
}

std::string Value::toString() const {
  std::stringstream out;
  out << "<Value type=" << type->toString() << ", cardinality=";
  if (cardinality.has_value()) {
    out << *cardinality;
  } else {
    out << "?";
  }

  if (min != nullptr) {
    out << " min=" << *min;
  }

  if (max != nullptr) {
    out << " max=" << *max;
  }

  // Surface unknown as "?". Unlike nullFraction, a known 0 is not omitted: a
  // trueFraction of 0 ("always false") is notable, whereas a nullFraction of 0
  // ("no nulls") is the unremarkable default.
  if (trueFraction.has_value()) {
    out << " trueFraction=" << *trueFraction;
  } else {
    out << " trueFraction=?";
  }

  // Distinguish unknown null fraction ("?") from a known zero (omitted).
  if (!nullFraction.has_value()) {
    out << " nullFraction=?";
  } else if (*nullFraction != 0) {
    out << " nullFraction=" << *nullFraction;
  }

  if (avgSizeInBytes.has_value()) {
    out << " avgSizeInBytes=" << *avgSizeInBytes;
  }

  out << ">";
  return out.str();
}

ColumnGroupCP SchemaTable::addIndex(
    const connector::TableLayout& layout,
    Distribution distribution,
    ColumnVector columns) {
  return columnGroups.emplace_back(
      make<ColumnGroup>(
          *this, layout, std::move(distribution), std::move(columns)));
}

ColumnGroupCP SchemaTable::primaryColumnGroup() const {
  const auto* primaryLayout = connectorTable->primaryLayout();
  for (auto* group : columnGroups) {
    if (group->layout == primaryLayout) {
      return group;
    }
  }
  VELOX_FAIL("Primary layout has no column group: {}", name().toString());
}

ColumnCP SchemaTable::findColumn(Name name) const {
  auto it = columns.find(name);
  VELOX_CHECK(it != columns.end(), "Column not found: {}", name);
  return it->second;
}

namespace {

// Clamps a known row count to >= 1 so cost math never divides by zero;
// propagates `nullopt` unchanged.
std::optional<float> connectorCardinality(
    const connector::Table& connectorTable) {
  const auto numRows = connectorTable.numRows();
  if (!numRows.has_value()) {
    return std::nullopt;
  }
  return std::max<float>(1, static_cast<float>(*numRows));
}

// Returns the bound, or nullptr if it is a NaN or infinite floating-point
// value, which cannot measure a range.
VariantCP finiteBound(const std::optional<velox::Variant>& bound) {
  if (!bound.has_value()) {
    return nullptr;
  }
  switch (bound->kind()) {
    case velox::TypeKind::REAL:
      if (!std::isfinite(bound->value<float>())) {
        return nullptr;
      }
      break;
    case velox::TypeKind::DOUBLE:
      if (!std::isfinite(bound->value<double>())) {
        return nullptr;
      }
      break;
    default:
      break;
  }
  return registerVariant(*bound);
}

} // namespace

Value Value::fromColumnStatistics(
    TypeCP type,
    const connector::ColumnStatistics& stats) {
  Value value(type);
  if (stats.numDistinct.has_value()) {
    value.cardinality = std::max<float>(1, stats.numDistinct.value());
  }
  value.min = finiteBound(stats.min);
  value.max = finiteBound(stats.max);
  value.nullFraction = stats.nullPct / 100.0f;
  value.avgSizeInBytes = stats.avgSizeInBytes;
  value.nullable = !stats.nonNull;
  // A flat map may report a child per key, which matches no child of 'type'.
  if (!stats.children.empty() && stats.children.size() == type->size()) {
    std::vector<Value> childValues;
    childValues.reserve(type->size());
    for (uint32_t i = 0; i < type->size(); ++i) {
      childValues.push_back(
          fromColumnStatistics(type->childAt(i).get(), stats.children[i]));
    }
    value.children = makeChildren(type, childValues);
  }
  // The connector must report bounds whose kind matches the column type.
  if (value.min != nullptr) {
    VELOX_CHECK_EQ(
        value.min->kind(),
        type->kind(),
        "Column statistics min kind must match the column type");
  }
  if (value.max != nullptr) {
    VELOX_CHECK_EQ(
        value.max->kind(),
        type->kind(),
        "Column statistics max kind must match the column type");
  }
  return clampCardinality(value);
}

SchemaTable::SchemaTable(const connector::Table& connectorTable)
    : SchemaTable(connectorTable, connectorTable.connectorId()) {}

SchemaTable::SchemaTable(
    const connector::Table& connectorTable,
    std::string_view metadataId)
    : connectorTable{&connectorTable},
      cardinality{connectorCardinality(connectorTable)},
      metadataId_{toName(metadataId)} {
  VELOX_CHECK(!metadataId.empty());
}

SchemaTableCP Schema::buildSchemaTable(
    const connector::Table& connectorTable,
    std::string_view metadataId) const {
  auto* schemaTable = make<SchemaTable>(connectorTable, metadataId);
  auto& schemaColumns = schemaTable->columns;

  const auto& tableColumns = connectorTable.columnMap();
  schemaColumns.reserve(tableColumns.size());
  for (const auto& [columnName, tableColumn] : tableColumns) {
    // Cardinality and null fraction are unknown when the connector
    // has no corresponding statistic; downstream cost-based decisions
    // fall back to safe defaults.
    auto* type = toType(tableColumn->type());
    auto* stats = tableColumn->stats();
    Value value =
        stats ? Value::fromColumnStatistics(type, *stats) : Value(type);

    auto* column = make<Column>(toName(columnName), nullptr, value);
    schemaColumns[column->name()] = column;
  }

  auto appendColumns = [&](const auto& from, auto& to) {
    VELOX_DCHECK(to.empty());
    to.reserve(from.size());
    for (const auto* column : from) {
      VELOX_CHECK_NOT_NULL(column);
      const auto& name = column->name();
      auto it = schemaColumns.find(toName(name));
      VELOX_CHECK(it != schemaColumns.end(), "Column not found: {}", name);
      to.push_back(it->second);
    }
  };

  for (const auto* layout : connectorTable.layouts()) {
    VELOX_CHECK_NOT_NULL(layout);
    ExprVector partition;
    appendColumns(layout->partitionColumns(), partition);

    ExprVector orderKeys;
    appendColumns(layout->orderColumns(), orderKeys);

    OrderTypeVector orderTypes;
    orderTypes.reserve(orderKeys.size());
    for (auto orderType : layout->sortOrder()) {
      orderTypes.push_back(
          orderType.isAscending
              ? (orderType.isNullsFirst ? OrderType::kAscNullsFirst
                                        : OrderType::kAscNullsLast)
              : (orderType.isNullsFirst ? OrderType::kDescNullsFirst
                                        : OrderType::kDescNullsLast));
    }
    VELOX_CHECK_EQ(orderKeys.size(), orderTypes.size());

    Distribution distribution(
        layout->partitionType().get(),
        std::move(partition),
        std::move(orderKeys),
        std::move(orderTypes));

    ColumnVector columns;
    appendColumns(layout->columns(), columns);
    schemaTable->addIndex(*layout, std::move(distribution), std::move(columns));
  }
  return schemaTable;
}

SchemaTableCP Schema::adoptConnectorTable(
    connector::TablePtr connectorTable) const {
  VELOX_CHECK_NOT_NULL(connectorTable);
  auto* schemaTable =
      buildSchemaTable(*connectorTable, connectorTable->connectorId());
  adoptedConnectorTables_.push_back(std::move(connectorTable));
  return schemaTable;
}

SchemaTableCP FOLLY_NULLABLE Schema::findTable(
    std::string_view connectorId,
    const SchemaTableName& tableName) const {
  auto& tables = connectorTables_.try_emplace(connectorId).first->second;
  auto& table = tables.try_emplace(tableName, Table{}).first->second;
  if (table.schemaTable) {
    return table.schemaTable;
  }

  VELOX_CHECK_NOT_NULL(source_);

  auto findStart = std::chrono::steady_clock::now();
  auto connectorTable = source_->findTable(std::string(connectorId), tableName);
  statsWriter_.addTiming(
      OptimizerMetrics::kFindTableWallNanos,
      std::chrono::steady_clock::now() - findStart);
  if (!connectorTable) {
    return nullptr;
  }

  auto* schemaTable = buildSchemaTable(*connectorTable, connectorId);
  table = {std::move(connectorTable), schemaTable};
  return schemaTable;
}

namespace {
ColumnCP findColumnByName(CPSpan<Column> columns, Name name) {
  for (auto column : columns) {
    if (column->name() == name) {
      return column;
    }
  }
  return nullptr;
}
} // namespace

bool SchemaTable::isUnique(CPSpan<Column> columns) const {
  for (auto index : columnGroups) {
    const auto numUnique = index->distribution.numKeysUnique();
    if (!numUnique) {
      continue;
    }

    if (std::all_of(
            index->columns.begin(),
            index->columns.begin() + numUnique,
            [&](ColumnCP column) {
              return findColumnByName(columns, column->name()) != nullptr;
            })) {
      return true;
    }
  }
  return false;
}

namespace {

std::optional<float>
combine(std::optional<float> card, size_t ith, float otherCard) {
  if (!card.has_value()) {
    return std::nullopt;
  }
  if (ith == 0) {
    return *card / otherCard;
  }
  if (otherCard > *card) {
    return 1;
  }
  return *card / otherCard;
}
} // namespace

IndexInfo SchemaTable::indexInfo(
    ColumnGroupCP index,
    CPSpan<Column> columnsSpan) const {
  IndexInfo info;
  info.index = index;
  info.scanCardinality = index->table->cardinality;

  const auto& distribution = index->distribution;

  const auto numSorting = distribution.orderTypes().size();
  const auto numUnique = distribution.numKeysUnique();

  PlanObjectSet covered;
  for (auto i = 0; i < numSorting || i < numUnique; ++i) {
    auto orderKey = distribution.orderKeys()[i];
    auto part = findColumnByName(columnsSpan, orderKey->as<Column>()->name());
    if (!part) {
      break;
    }

    covered.add(part);
    if (i < numSorting) {
      // Refine the scan cardinality only when the order key's NDV is known;
      // otherwise leave it unchanged.
      const auto orderKeyNdv = orderKey->value().cardinality;
      if (orderKeyNdv.has_value()) {
        info.scanCardinality = combine(info.scanCardinality, i, *orderKeyNdv);
      }
      info.lookupKeys.push_back(part);
    }
    if (i == numUnique - 1) {
      info.unique = true;
    }
  }

  // A layout may advertise lookup keys without being sorted on them, in which
  // case the loop above found nothing. Match the declared keys in order and
  // stop at the first one the query does not constrain, since a lookup can
  // only use a leading prefix of the key.
  if (info.lookupKeys.empty()) {
    for (const auto* lookupKey : index->layout->lookupKeys()) {
      auto part = findColumnByName(columnsSpan, toName(lookupKey->name()));
      if (!part) {
        break;
      }
      covered.add(part);
      info.lookupKeys.push_back(part);
    }
  }

  for (auto column : columnsSpan) {
    if (covered.contains(column)) {
      continue;
    }

    if (!findColumnByName(index->columns, column->name())) {
      continue;
    }

    covered.add(column);
  }

  info.coveredColumns = std::move(covered);
  return info;
}

ColumnCP IndexInfo::schemaColumn(ColumnCP keyValue) const {
  for (auto& column : index->columns) {
    if (column->name() == keyValue->name()) {
      return column;
    }
  }
  return nullptr;
}

namespace {
// Returns true if 'lhs' and 'rhs' have equal length and are pairwise
// doNotUseSameOrEqual.
bool keysEquivalent(const ExprVector& lhs, const ExprVector& rhs) {
  if (lhs.size() != rhs.size()) {
    return false;
  }
  for (size_t i = 0; i < lhs.size(); ++i) {
    if (!lhs[i]->doNotUseSameOrEqual(*rhs[i])) {
      return false;
    }
  }
  return true;
}
} // namespace

bool Distribution::isSamePartition(const DesiredDistribution& other) const {
  return partitionType() == other.partitionType &&
      keysEquivalent(partitionKeys(), other.partitionKeys);
}

bool Distribution::isCopartitionedWith(const DesiredDistribution& other) const {
  auto* thisPartitionType = partitionType();
  if (thisPartitionType != other.partitionType) {
    if (thisPartitionType == nullptr || other.partitionType == nullptr ||
        thisPartitionType->copartition(*other.partitionType) == nullptr) {
      return false;
    }
  }

  return !partitionKeys().empty() &&
      keysEquivalent(partitionKeys(), other.partitionKeys);
}

bool Distribution::isSamePartition(const Distribution& other) const {
  if (kind() != other.kind() || partitionType() != other.partitionType()) {
    return false;
  }
  if (isBroadcast() || isGather()) {
    // Broadcast: every task gets all rows. Gather: one task gets all rows.
    // Both are trivially co-partitioned with themselves.
    return true;
  }
  // No partition keys means there is nothing to co-partition on.
  return !partitionKeys().empty() &&
      keysEquivalent(partitionKeys(), other.partitionKeys());
}

bool Distribution::isSameOrder(const Distribution& other) const {
  return keysEquivalent(orderKeys(), other.orderKeys()) &&
      orderTypes() == other.orderTypes();
}

namespace {

// Returns the lowest index 'i' such that 'key' is doNotUseSameOrEqual to
// 'exprs[i]', or nullopt if none.
std::optional<size_t> findEquivalentIndex(ExprCP key, const ExprVector& exprs) {
  for (size_t i = 0; i < exprs.size(); ++i) {
    if (key->doNotUseSameOrEqual(*exprs[i])) {
      return i;
    }
  }
  return std::nullopt;
}

} // namespace

Distribution Distribution::rename(
    const ExprVector& exprs,
    const ColumnVector& names) const {
  VELOX_DCHECK_EQ(exprs.size(), names.size());

  // Broadcast and arbitrary are exchange kinds, not properties a downstream
  // consumer inherits.
  if (isBroadcast() || isArbitrary()) {
    return Distribution{};
  }

  // Each key is remapped onto any output column it is value-equal to, not only
  // the identical column. This is safe because column equivalences come only
  // from inner-join equalities (see Column::doNotUseEquals): an equi-equal
  // column holds the same value on every row, so the distribution property is
  // preserved.
  ExprVector partitionKeys;
  partitionKeys.reserve(partitionKeys_.size());
  for (const auto& key : partitionKeys_) {
    auto index = findEquivalentIndex(key, exprs);
    if (!index.has_value()) {
      partitionKeys.clear();
      break;
    }
    partitionKeys.push_back(names[*index]);
  }

  ExprVector orderKeys;
  OrderTypeVector orderTypes;
  for (size_t i = 0; i < orderKeys_.size(); ++i) {
    auto index = findEquivalentIndex(orderKeys_[i], exprs);
    if (!index.has_value()) {
      break;
    }
    orderKeys.push_back(names[*index]);
    orderTypes.push_back(orderTypes_[i]);
  }

  ExprVector clusterKeys;
  clusterKeys.reserve(clusterKeys_.size());
  for (const auto& key : clusterKeys_) {
    auto index = findEquivalentIndex(key, exprs);
    if (index.has_value()) {
      clusterKeys.push_back(names[*index]);
    }
  }

  const auto numKeysUnique =
      orderKeys.size() >= static_cast<size_t>(numKeysUnique_) ? numKeysUnique_
                                                              : 0;

  return Distribution(
      kind_,
      partitionType_,
      std::move(partitionKeys),
      std::move(orderKeys),
      std::move(orderTypes),
      numKeysUnique,
      std::move(clusterKeys));
}

namespace {

void exprsToString(const ExprVector& exprs, std::stringstream& out) {
  for (size_t i = 0, size = exprs.size(); i < size; ++i) {
    if (i > 0) {
      out << ", ";
    }
    out << exprs[i]->toString();
  }
}

} // namespace

std::string Distribution::toString() const {
  if (isBroadcast()) {
    return "broadcast";
  }

  if (isGather()) {
    return "gather";
  }

  std::stringstream out;
  if (!partitionKeys().empty()) {
    out << "P ";
    exprsToString(partitionKeys(), out);
    if (partitionType() != nullptr) {
      out << " " << partitionType()->toString();
    } else {
      out << " Velox hash";
    }
  }
  if (!orderKeys().empty()) {
    out << " O ";
    exprsToString(orderKeys(), out);
  }
  if (!clusterKeys().empty()) {
    out << " C ";
    exprsToString(clusterKeys(), out);
  }
  if (numKeysUnique() && numKeysUnique() >= orderKeys().size()) {
    out << " first " << numKeysUnique() << " unique";
  }
  return out.str();
}

float ColumnGroup::lookupCost(float range) const {
  // Add 2 because it takes a compare and access also if hitting the
  // same row. log(1) == 0, so this would other wise be zero cost.
  return Costs::kKeyCompareCost * std::log(range + 2) /
      std::numbers::ln2_v<float>;
}

} // namespace facebook::axiom::optimizer

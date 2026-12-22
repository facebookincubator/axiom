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
#include "axiom/optimizer/Filters.h"
#include "axiom/optimizer/OptimizerMetrics.h"
#include "axiom/optimizer/PlanUtils.h"
#include "velox/connectors/ConnectorRegistry.h"

#include <algorithm>

namespace facebook::axiom::optimizer {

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

    Distribution distribution(std::move(partition), /*numKeysUnique=*/0);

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

} // namespace facebook::axiom::optimizer

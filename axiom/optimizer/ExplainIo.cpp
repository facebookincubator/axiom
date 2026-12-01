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

#include "axiom/optimizer/ExplainIo.h"

#include <algorithm>
#include <set>

#include <folly/ConstexprMath.h>
#include <folly/dynamic.h>
#include <folly/json.h>

#include "axiom/optimizer/Domain.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {

// Serializes a table reference (catalog + schema + table) to JSON.
folly::dynamic tableToJson(
    const std::string& connectorId,
    const SchemaTableName& tableName) {
  return folly::dynamic::object("catalog", connectorId)(
      "schemaTable",
      folly::dynamic::object("schema", tableName.schema)(
          "table", tableName.table));
}

// Serializes a Range to JSON.
folly::dynamic rangeToJson(const Range& range) {
  folly::dynamic result = folly::dynamic::object;
  if (range.isSingleValue()) {
    folly::dynamic bound = folly::dynamic::object(
        "value", range.low()->value.serialize()["value"])("bound", "EXACTLY");
    result["low"] = bound;
    result["high"] = bound;
  } else {
    if (range.low()) {
      result["low"] = folly::dynamic::object(
          "value", range.low()->value.serialize()["value"])(
          "bound", range.low()->inclusive ? "EXACTLY" : "ABOVE");
    }
    if (range.high()) {
      result["high"] = folly::dynamic::object(
          "value", range.high()->value.serialize()["value"])(
          "bound", range.high()->inclusive ? "EXACTLY" : "BELOW");
    }
  }
  return result;
}

// Serializes a Domain to JSON.
folly::dynamic domainToJson(const Domain& domain) {
  folly::dynamic result = folly::dynamic::object;
  result["nullsAllowed"] = domain.nullsAllowed();
  folly::dynamic ranges = folly::dynamic::array;
  for (const auto& range : domain.ranges()) {
    ranges.push_back(rangeToJson(range));
  }
  result["ranges"] = std::move(ranges);
  return result;
}

// Computes the combined Domain for a column from the table's columnFilters.
// columnFilters are conjuncts (ANDed), so unconvertible filters are skipped
// (making the result broader, which is safe).
Domain columnDomain(ColumnCP column, const ExprVector& columnFilters) {
  Domain domain = Domain::all();
  for (auto* filterExpr : columnFilters) {
    if (!filterExpr->is(PlanType::kCallExpr)) {
      continue;
    }

    // Only single-column predicates map to a per-column domain.
    if (filterExpr->columns().size() != 1) {
      continue;
    }
    if (!filterExpr->columns().contains(column)) {
      continue;
    }

    auto filterDomain = exprToDomain(filterExpr);
    if (!filterDomain) {
      // Cannot convert; skip this conjunct (broader is safe).
      continue;
    }
    domain = domain.intersect(*filterDomain);
  }
  return domain;
}

// The tightest Domain implied by 'expr' for 'column': OR unites branches, AND
// intersects, an atom on 'column' converts via exprToDomain, anything else is
// all(). Hence all() unless every disjunct constrains 'column'.
Domain projectToColumn(ExprCP expr, ColumnCP column) {
  if (expr->is(PlanType::kCallExpr)) {
    const auto* call = expr->as<Call>();
    if (call->name() == SpecialFormCallNames::kAnd) {
      Domain domain = Domain::all();
      for (auto* arg : call->args()) {
        domain = domain.intersect(projectToColumn(arg, column));
      }
      return domain;
    }
    if (call->name() == SpecialFormCallNames::kOr) {
      Domain domain = Domain::none();
      for (auto* arg : call->args()) {
        domain = domain.unite(projectToColumn(arg, column));
      }
      return domain;
    }
  }

  const auto& columns = expr->columns();
  if (columns.size() == 1 && columns.contains(column)) {
    if (auto domain = exprToDomain(expr)) {
      return *domain;
    }
  }
  return Domain::all();
}

// An includeInExplainIo column paired with its connector metadata.
struct IoColumn {
  ColumnCP column{nullptr};
  const connector::Column* connectorColumn{nullptr};
};

// The base table's includeInExplainIo columns, ordered with the
// ioColumnPriority columns first (finest-grained first) and the rest in
// declaration order.
std::vector<IoColumn> ioColumnsOf(
    BaseTableCP baseTable,
    const connector::Table& connectorTable) {
  std::vector<IoColumn> declared;
  for (auto* column : baseTable->columns) {
    const auto* schemaColumn = column->schemaColumn();
    if (!schemaColumn) {
      continue;
    }
    const auto* connectorColumn =
        connectorTable.findColumn(schemaColumn->name());
    VELOX_CHECK_NOT_NULL(connectorColumn);
    if (connectorColumn->includeInExplainIo()) {
      declared.push_back({column, connectorColumn});
    }
  }

  const auto priority = connectorTable.ioColumnPriority();
  std::vector<IoColumn> ordered;
  ordered.reserve(declared.size());
  for (const auto& name : priority) {
    for (const auto& ioColumn : declared) {
      if (ioColumn.connectorColumn->name() == name) {
        ordered.push_back(ioColumn);
        break;
      }
    }
  }
  for (const auto& ioColumn : declared) {
    const auto& name = ioColumn.connectorColumn->name();
    if (std::find(priority.begin(), priority.end(), name) == priority.end()) {
      ordered.push_back(ioColumn);
    }
  }
  return ordered;
}

// Chooses the IO column to collapse a single cross-column 'filter' onto: the
// first (finest-grained) 'ioColumns' entry it constrains in every disjunct.
// Returns that column and the projected domain, or nullopt.
std::optional<std::pair<ColumnCP, Domain>> chooseColumnForFilter(
    const std::vector<IoColumn>& ioColumns,
    ExprCP filter) {
  for (const auto& ioColumn : ioColumns) {
    auto domain = projectToColumn(filter, ioColumn.column);
    if (!domain.isAll()) {
      return std::make_pair(ioColumn.column, std::move(domain));
    }
  }
  return std::nullopt;
}

// Per-column domains implied by the multi-column filters. Each filter collapses
// onto its own best column, so different filters may target different columns;
// a column targeted by several filters intersects their domains.
folly::F14FastMap<ColumnCP, Domain> collapseCrossColumnFilters(
    const std::vector<IoColumn>& ioColumns,
    const ExprVector& filters) {
  folly::F14FastMap<ColumnCP, Domain> byColumn;
  for (auto* filter : filters) {
    if (filter->columns().size() <= 1) {
      continue;
    }
    auto chosen = chooseColumnForFilter(ioColumns, filter);
    if (!chosen) {
      continue;
    }

    auto it = byColumn.find(chosen->first);
    if (it == byColumn.end()) {
      byColumn.emplace(chosen->first, std::move(chosen->second));
    } else {
      it->second = it->second.intersect(chosen->second);
    }
  }
  return byColumn;
}

// Per-column domains for a single table. Maps connector column name to Domain.
using ColumnDomainMap = folly::F14FastMap<std::string, Domain>;

// Computes column domains for a single BaseTable from 'filters' (the scan's
// conjuncts). Returns nullopt if any explain_io column has an empty domain
// (table should be excluded).
std::optional<ColumnDomainMap> computeColumnDomains(
    BaseTableCP baseTable,
    const ExprVector& filters) {
  const auto* connectorTable = baseTable->schemaTable->connectorTable;
  const auto ioColumns = ioColumnsOf(baseTable, *connectorTable);
  const auto collapseByColumn = collapseCrossColumnFilters(ioColumns, filters);

  ColumnDomainMap domains;
  for (const auto& ioColumn : ioColumns) {
    const auto typeKind = ioColumn.connectorColumn->type()->kind();
    VELOX_USER_CHECK(
        typeKind == velox::TypeKind::VARCHAR ||
            typeKind == velox::TypeKind::BOOLEAN ||
            typeKind == velox::TypeKind::TINYINT ||
            typeKind == velox::TypeKind::SMALLINT ||
            typeKind == velox::TypeKind::INTEGER ||
            typeKind == velox::TypeKind::BIGINT,
        "Unsupported type for EXPLAIN IO column. "
        "Only VARCHAR, BOOLEAN, and integer types are supported: {}.{} {}",
        baseTable->schemaTable->name(),
        ioColumn.connectorColumn->name(),
        ioColumn.connectorColumn->type()->toString());

    auto domain = columnDomain(ioColumn.column, filters);
    if (auto it = collapseByColumn.find(ioColumn.column);
        it != collapseByColumn.end()) {
      domain = domain.intersect(it->second);
    }
    if (domain.isNone()) {
      return std::nullopt;
    }

    domains.emplace(ioColumn.connectorColumn->name(), std::move(domain));
  }

  return domains;
}

// Merges another scan's column domains into 'target' by uniting the two scans'
// domains per column. A column present in only one scan is unconstrained (all)
// in the other, so its union is all and it is dropped rather than carried over.
void mergeColumnDomains(ColumnDomainMap& target, const ColumnDomainMap& other) {
  for (auto it = target.begin(); it != target.end();) {
    auto otherIt = other.find(it->first);
    if (otherIt == other.end()) {
      it = target.erase(it);
    } else {
      it->second = it->second.unite(otherIt->second);
      ++it;
    }
  }
}

// Serializes column domains to JSON, omitting unconstrained columns.
// Sorts by column name for deterministic output.
folly::dynamic columnDomainsToJson(
    const ColumnDomainMap& domains,
    const connector::Table& connectorTable) {
  std::vector<std::string> columnNames;
  for (const auto& [columnName, domain] : domains) {
    if (!domain.isAll()) {
      columnNames.push_back(columnName);
    }
  }
  std::sort(columnNames.begin(), columnNames.end());

  folly::dynamic constraints = folly::dynamic::array;
  for (const auto& columnName : columnNames) {
    auto* connectorColumn = connectorTable.findColumn(columnName);
    const auto& domain = domains.at(columnName);
    folly::dynamic constraint = folly::dynamic::object;
    constraint["columnName"] = columnName;
    constraint["typeSignature"] = connectorColumn->type()->name();
    constraint["domain"] = domainToJson(domain);
    constraints.push_back(std::move(constraint));
  }
  return constraints;
}

// Sum of two counts, unknown when either is. Saturates at the uint64_t maximum:
// a total that wrapped around would pass any limit.
std::optional<uint64_t> addCounts(
    std::optional<uint64_t> lhs,
    std::optional<uint64_t> rhs) {
  if (!lhs.has_value() || !rhs.has_value()) {
    return std::nullopt;
  }
  return folly::constexpr_add_overflow_clamped(*lhs, *rhs);
}

// The counts of an estimate. A count unknown for one of the scans summed is
// unknown for the sum: adding up the rest would under-size the query.
struct IoCounts {
  std::optional<uint64_t> outputRowCount{0};
  std::optional<uint64_t> inputRowCount{0};
  std::optional<uint64_t> inputSizeInBytes{0};
  std::optional<uint64_t> totalSizeInBytes{0};
  std::optional<uint64_t> numSplits{0};

  static IoCounts unknown() {
    return {
        .outputRowCount = std::nullopt,
        .inputRowCount = std::nullopt,
        .inputSizeInBytes = std::nullopt,
        .totalSizeInBytes = std::nullopt,
        .numSplits = std::nullopt,
    };
  }

  void add(const IoCounts& other) {
    outputRowCount = addCounts(outputRowCount, other.outputRowCount);
    inputRowCount = addCounts(inputRowCount, other.inputRowCount);
    inputSizeInBytes = addCounts(inputSizeInBytes, other.inputSizeInBytes);
    totalSizeInBytes = addCounts(totalSizeInBytes, other.totalSizeInBytes);
    numSplits = addCounts(numSplits, other.numSplits);
  }

  bool allKnown() const {
    return outputRowCount.has_value() && inputRowCount.has_value() &&
        inputSizeInBytes.has_value() && totalSizeInBytes.has_value() &&
        numSplits.has_value();
  }

  // Adds the known counts to 'json'.
  void addTo(folly::dynamic& json) const {
    const auto addIfKnown = [&](std::string_view name,
                                std::optional<uint64_t> count) {
      if (count.has_value()) {
        json[name] = *count;
      }
    };
    addIfKnown("outputRowCount", outputRowCount);
    addIfKnown("inputRowCount", inputRowCount);
    addIfKnown("inputSizeInBytes", inputSizeInBytes);
    addIfKnown("totalSizeInBytes", totalSizeInBytes);
    addIfKnown("numSplits", numSplits);
  }
};

// The estimate of one input table. Counts, sizes included, add up over its
// scans, since each scan reads its rows; partitions are those any of its scans
// selects, each counted once.
class TableIoEstimate {
 public:
  void add(const ScanIoEstimate& scan) {
    ++numScans_;
    counts_.add({
        .outputRowCount = scan.outputRowCount,
        .inputRowCount = scan.inputRowCount,
        .inputSizeInBytes = scan.inputSizeInBytes,
        .totalSizeInBytes = scan.summary.has_value()
            ? scan.summary->totalSizeInBytes
            : std::nullopt,
        .numSplits = scan.numSplits,
    });
    errors_.insert(errors_.end(), scan.errors.begin(), scan.errors.end());

    if (!scan.summary.has_value()) {
      summarized_ = false;
      return;
    }
    const auto& summary = *scan.summary;
    if (!summary.numPartitions.has_value()) {
      return;
    }
    ++numPartitionedScans_;
    numScanPartitions_ = *summary.numPartitions;
    listsAllPartitions_ &=
        summary.partitionNames.size() == *summary.numPartitions;
    partitionNames_.insert(
        summary.partitionNames.begin(), summary.partitionNames.end());
  }

  // Unknown when no scan of the table was estimated.
  IoCounts counts() const {
    return numScans_ > 0 ? counts_ : IoCounts::unknown();
  }

  // True when every scan of the table was summarized.
  bool summarized() const {
    return summarized_;
  }

  bool partitioned() const {
    return numPartitionedScans_ > 0;
  }

  // The number of distinct partitions the scans select. Unknown when a scan was
  // not summarized, and when there are several scans and one of them did not
  // list all of its partitions, since which partitions they share is then
  // unknown.
  std::optional<uint64_t> numPartitions() const {
    if (!partitioned() || !summarized_) {
      return std::nullopt;
    }
    if (listsAllPartitions_) {
      return partitionNames_.size();
    }
    if (numPartitionedScans_ == 1) {
      return numScanPartitions_;
    }
    return std::nullopt;
  }

  bool complete() const {
    return numScans_ > 0 && summarized_ && errors_.empty() &&
        counts_.allKnown() && (!partitioned() || numPartitions().has_value());
  }

  folly::dynamic toJson() const {
    folly::dynamic result = folly::dynamic::object;
    counts().addTo(result);
    if (partitioned()) {
      if (const auto count = numPartitions()) {
        result["numPartitions"] = *count;
      }
      folly::dynamic names = folly::dynamic::array;
      for (const auto& name : partitionNames_) {
        if (names.size() == kMaxExplainIoPartitionNames) {
          break;
        }
        names.push_back(name);
      }
      result["partitionNames"] = std::move(names);
      result["partitionNamesTruncated"] = !summarized_ ||
          !listsAllPartitions_ ||
          partitionNames_.size() > kMaxExplainIoPartitionNames;
    }
    result["complete"] = complete();
    if (!errors_.empty()) {
      folly::dynamic errors = folly::dynamic::array;
      for (const auto& error : errors_) {
        errors.push_back(error);
      }
      result["errors"] = std::move(errors);
    }
    return result;
  }

 private:
  size_t numScans_{0};
  IoCounts counts_;
  std::vector<std::string> errors_;
  bool summarized_{true};
  size_t numPartitionedScans_{0};
  bool listsAllPartitions_{true};
  // Partitions the only partitioned scan selects. Read only when there is one.
  uint64_t numScanPartitions_{0};
  std::set<std::string> partitionNames_;
};

// The estimate over all input tables.
class TotalIoEstimate {
 public:
  void add(const TableIoEstimate& table) {
    counts_.add(table.counts());
    if (!table.summarized()) {
      // The table may be partitioned.
      numPartitions_ = std::nullopt;
    } else if (table.partitioned()) {
      partitioned_ = true;
      numPartitions_ = addCounts(numPartitions_, table.numPartitions());
    }
    complete_ &= table.complete();
  }

  folly::dynamic toJson() const {
    folly::dynamic result = folly::dynamic::object;
    counts_.addTo(result);
    if (partitioned_ && numPartitions_.has_value()) {
      result["numPartitions"] = *numPartitions_;
    }
    result["complete"] = complete_;
    return result;
  }

 private:
  IoCounts counts_;
  bool partitioned_{false};
  std::optional<uint64_t> numPartitions_{0};
  bool complete_{true};
};

} // namespace

std::string explainIo(
    const std::vector<std::pair<BaseTableCP, ExprVector>>& tableFilters,
    std::optional<CatalogSchemaTableName> outputTable,
    const std::optional<std::vector<ScanIoEstimate>>& estimates) {
  // Group input tables by connector table and merge column domains. Multiple
  // scans of the same table (e.g., UNION ALL branches) are combined by
  // uniting their per-column domains.
  folly::F14FastMap<const connector::Table*, ColumnDomainMap> mergedDomains;
  std::vector<const connector::Table*> tableOrder;

  for (const auto& [baseTable, filters] : tableFilters) {
    auto domains = computeColumnDomains(baseTable, filters);
    if (!domains) {
      continue;
    }

    auto* connectorTable = baseTable->schemaTable->connectorTable;
    auto it = mergedDomains.find(connectorTable);
    if (it == mergedDomains.end()) {
      tableOrder.push_back(connectorTable);
      mergedDomains.emplace(connectorTable, std::move(*domains));
    } else {
      mergeColumnDomains(it->second, *domains);
    }
  }

  // Sort by connector ID, schema, table for deterministic output.
  std::sort(
      tableOrder.begin(),
      tableOrder.end(),
      [](const auto* lhs, const auto* rhs) {
        // Use pointer identity for same-table dedup, but sort by name.
        if (lhs == rhs) {
          return false;
        }
        // Connector ID comes from the table's layouts.
        const auto& lhsId = lhs->connectorId();
        const auto& rhsId = rhs->connectorId();
        if (lhsId != rhsId) {
          return lhsId < rhsId;
        }
        if (lhs->name().schema != rhs->name().schema) {
          return lhs->name().schema < rhs->name().schema;
        }
        return lhs->name().table < rhs->name().table;
      });

  folly::dynamic tableInfos = folly::dynamic::array;
  TotalIoEstimate total;

  for (auto* connectorTable : tableOrder) {
    folly::dynamic tableInfo = folly::dynamic::object;
    tableInfo["table"] =
        tableToJson(connectorTable->connectorId(), connectorTable->name());
    tableInfo["columnConstraints"] =
        columnDomainsToJson(mergedDomains[connectorTable], *connectorTable);
    if (estimates.has_value()) {
      TableIoEstimate estimate;
      for (const auto& scan : *estimates) {
        if (scan.table.catalogName == connectorTable->connectorId() &&
            scan.table.schemaTableName == connectorTable->name()) {
          estimate.add(scan);
        }
      }
      tableInfo["estimate"] = estimate.toJson();
      total.add(estimate);
    }
    tableInfos.push_back(std::move(tableInfo));
  }

  folly::dynamic root = folly::dynamic::object;
  root["inputTableColumnInfos"] = std::move(tableInfos);
  if (estimates.has_value()) {
    root["totalEstimate"] = total.toJson();
  }

  if (outputTable) {
    root["outputTable"] =
        tableToJson(outputTable->catalogName, outputTable->schemaTableName);
  }

  folly::json::serialization_opts opts;
  opts.pretty_formatting = true;
  opts.sort_keys = false;
  return folly::json::serialize(root, opts);
}

} // namespace facebook::axiom::optimizer

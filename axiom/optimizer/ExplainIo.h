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

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "axiom/common/CatalogSchemaTableName.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

/// Most partition names EXPLAIN (TYPE IO) lists for one table.
constexpr size_t kMaxExplainIoPartitionNames{1'000};

/// What EXPLAIN (TYPE IO) estimates for one scan of an input table. A count is
/// std::nullopt when unknown.
struct ScanIoEstimate {
  /// The input table the scan reads.
  CatalogSchemaTableName table;

  /// Rows the scan produces after the filters the connector applies.
  std::optional<uint64_t> outputRowCount;

  /// Rows the scan reads; see BaseTable::numRawInputRows.
  std::optional<uint64_t> inputRowCount;

  /// Bytes the scan reads; see BaseTable::numRawInputBytes().
  std::optional<uint64_t> inputSizeInBytes;

  /// Splits the scan produces; see BaseTable::numSplits.
  std::optional<uint64_t> numSplits;

  /// std::nullopt when the connector does not summarize the scan.
  std::optional<connector::ScanSummary> summary;

  /// Errors the connector raised for the scan.
  std::vector<std::string> errors;
};

/// Generates EXPLAIN IO JSON from a set of input tables and their scan filters.
///
/// For each (BaseTable, filters) pair, extracts column constraints from
/// 'filters' for columns marked with includeInExplainIo (e.g., partition
/// columns), grouping and merging by connector table. If 'outputTable' is
/// provided (INSERT/CTAS), includes it in the JSON output. This is the shared
/// core used by both the v1 (DerivedTable) and v2 (Scan tree) optimizers.
///
/// When 'estimates' is set, each input table gains an "estimate" built from the
/// estimates of its scans, and the root gains a "totalEstimate" over all
/// tables.
std::string explainIo(
    const std::vector<std::pair<BaseTableCP, ExprVector>>& tableFilters,
    std::optional<CatalogSchemaTableName> outputTable,
    const std::optional<std::vector<ScanIoEstimate>>& estimates);

} // namespace facebook::axiom::optimizer

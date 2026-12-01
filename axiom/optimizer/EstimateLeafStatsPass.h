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

#include <vector>

#include <folly/ExceptionWrapper.h>

#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "velox/core/QueryCtx.h"

namespace facebook::axiom::optimizer {

class Builder;

/// Applies connector filtered-table statistics and removes proven-empty
/// subtrees.
class EstimateLeafStatsPass {
 public:
  /// Outcome of the connector statistics request for one Scan.
  struct ScanEstimate {
    ScanCP scan{nullptr};

    /// The error the connector raised. The scan's BaseTable then keeps the
    /// statistics it had.
    folly::exception_wrapper error;

    /// True when the connector returned statistics, which are now in the
    /// scan's BaseTable.
    bool hasStats{false};

    /// True when metadata proves that the scan reads no rows.
    bool isKnownEmpty{false};
  };

  /// For each Scan reachable from 'root', calls
  /// `TableLayout::co_estimateStats` with the handle its `Scan` points at, all
  /// concurrently, and writes the result into the scan's `BaseTable` and
  /// columns as run() describes. Returns the outcome of each request in scan
  /// order. An error the connector raises is returned for its scan instead of
  /// thrown, so the other scans' results stay usable; an error preparing the
  /// requests is thrown. Each Scan must have a read handle, so 'root' must have
  /// gone through filter pushdown with connector pushdown offered.
  static std::vector<ScanEstimate> estimateScans(
      NodeCP root,
      const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
      const OptimizerSession& session);

  /// For each Scan reachable from 'root', calls
  /// `TableLayout::co_estimateStats` with the handle its `Scan` points at, and
  /// writes the post-filter row count into `BaseTable::filteredCardinality` and
  /// the per-column min/max/ndv into each `Column::value()`, in place;
  /// join-order planning then reads these via `EstimateProvider`. Runs after
  /// filter pushdown and before join-order planning. The caller gates this on
  /// the `useFilteredTableStats` option; when it does not run, or a connector
  /// returns no stats for a table, that table's `filteredCardinality` stays 0
  /// and `EstimateProvider` falls back to constraint-based selectivity.
  /// When connector metadata proves that a scan is empty, propagates that fact
  /// upward and materializes Values where the fact cannot propagate farther or
  /// at the root. 'session' supplies connector sessions.
  static NodeCP run(
      NodeCP root,
      ColumnVector& outputColumns,
      Builder& builder,
      velox::core::ExpressionEvaluator& evaluator,
      const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
      const OptimizerSession& session);
};

} // namespace facebook::axiom::optimizer

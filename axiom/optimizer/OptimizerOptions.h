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

#include <folly/container/F14Map.h>
#include <cstdint>
#include <unordered_map>

#include "axiom/common/Enums.h"
#include "velox/common/config/ConfigProvider.h"

namespace facebook::axiom::optimizer {

struct OptimizerOptions : public velox::config::ConfigProvider {
  // Property name constants.
  static constexpr std::string_view kUseFilteredTableStats =
      "use_filtered_table_stats";
  static constexpr std::string_view kSyntacticJoinOrder =
      "syntactic_join_order";
  static constexpr std::string_view kBroadcastSizeLimit =
      "broadcast_size_limit";
  static constexpr std::string_view kDphypEnumerationBudget =
      "dphyp_enumeration_budget";
  static constexpr std::string_view kSmallQueryMaxScanRows =
      "small_query_max_scan_rows";
  static constexpr std::string_view kSmallQueryNumWorkers =
      "small_query_num_workers";
  static constexpr std::string_view kSmallQueryMaxSplits =
      "small_query_max_splits";
  static constexpr std::string_view kSmallQueryMaxScanBytes =
      "small_query_max_scan_bytes";
  static constexpr std::string_view kHashPartitionCount =
      "hash_partition_count";
  static constexpr std::string_view kMinColumnarChannelsForCompactRow =
      "min_columnar_channels_for_compact_row";
  static constexpr std::string_view kMaxDuplicatedLiteralBytes =
      "max_duplicated_literal_bytes";
  static constexpr std::string_view kRecursionLimit = "recursion_limit";
  static constexpr std::string_view kMaxPlanObjects = "max_plan_objects";

  // Default values — single source of truth for field initializers
  // and properties().
  static constexpr int64_t kSmallQueryMaxScanRowsDefault = 0;
  static constexpr int32_t kSmallQueryNumWorkersDefault = 1;
  static constexpr int64_t kSmallQueryMaxSplitsDefault = 0;
  static constexpr std::string_view kSmallQueryMaxScanBytesDefault = "0B";
  static constexpr int32_t kHashPartitionCountDefault = 0;
  static constexpr int32_t kMinColumnarChannelsForCompactRowDefault = 1'000;
  static constexpr std::string_view kMaxDuplicatedLiteralBytesDefault = "64KB";
  static constexpr int64_t kMaxDuplicatedLiteralBytesDefaultValue = 64LL << 10;
  // 100 MB. The string form is the user-facing default and accepts capacity
  // units; the bytes form initializes the parsed field.
  static constexpr std::string_view kBroadcastSizeLimitDefault = "100MB";
  static constexpr int64_t kBroadcastSizeLimitDefaultBytes = 100LL << 20;
  static constexpr int32_t kDphypEnumerationBudgetDefault = 100'000;
  static constexpr int32_t kRecursionLimitDefault = 1'000;
  // Bounds planning memory, which grows with the square of this count, so a
  // higher limit costs quadratically more. Set well above the plan size of an
  // ordinary query: a plan that reaches it is expanding, not merely large.
  static constexpr int32_t kMaxPlanObjectsDefault = 100'000;
  static constexpr bool kUseFilteredTableStatsDefault = true;
  static constexpr bool kSyntacticJoinOrderDefault = false;

  /// Constructs with code defaults only.
  OptimizerOptions();

  /// Constructs a config-file-aware provider. Config-file values override
  /// code defaults in the output of `properties()`, enabling the three-layer
  /// cascade: code default -> config file -> session override.
  explicit OptimizerOptions(
      std::unordered_map<std::string, std::string> configOverrides);

  /// Fails a query that creates more than this many plan objects. Planning
  /// memory grows with the square of this count, so raising it is expensive:
  /// 5x the limit is ~25x the memory.
  int32_t maxPlanObjects{kMaxPlanObjectsDefault};

  /// A SELECT query whose scans are estimated to read at most this many rows in
  /// total is small. A query that reads more, or whose scans report no
  /// estimate, keeps the worker count the caller supplied.
  /// 0, the default, disables the decision.
  int64_t smallQueryMaxScanRows{kSmallQueryMaxScanRowsDefault};

  /// The worker count a small query runs on, capped by the count the caller
  /// supplied.
  int32_t smallQueryNumWorkers{kSmallQueryNumWorkersDefault};

  /// A small query's scans must also produce at most this many splits in
  /// total. A query whose scans report no split estimate is then not small.
  /// Applies only when 'smallQueryMaxScanRows' enables the decision. 0, the
  /// default, disables the limit.
  int64_t smallQueryMaxSplits{kSmallQueryMaxSplitsDefault};

  /// A small query's scans must also read at most this many bytes in total.
  /// A scan reads its rows times its bytes per row. A query whose scans report
  /// no bytes-per-row estimate is then not small. Applies only when
  /// 'smallQueryMaxScanRows' enables the decision. 0, the default, disables the
  /// limit.
  int64_t smallQueryMaxScanBytes{0};

  /// The number of tasks a hash-partitioned stage runs, capped by the worker
  /// count the caller supplied. 0, the default, uses that worker count.
  /// Bucketed stages keep the bucket count.
  int32_t hashPartitionCount{kHashPartitionCountDefault};

  /// Tasks a hash-partitioned stage runs given 'numWorkers' available:
  /// 'hashPartitionCount' capped by 'numWorkers', or 'numWorkers' when unset.
  int32_t hashStageTasks(int32_t numWorkers) const {
    return hashPartitionCount > 0 ? std::min(hashPartitionCount, numWorkers)
                                  : numWorkers;
  }

  /// Whether a write gets an exchange of its own, whose consumers the runtime
  /// sizes to the data. Applies to writes whose layout requires no
  /// distribution and whose rows come from more than one task: a distribution
  /// the layout requires takes precedence, and rows that one task produces are
  /// written by that task. The application chooses the value for its runtime.
  enum class ScaleWriters {
    /// No added exchange: the write runs in the stage that produces its rows.
    kOff,
    /// An arbitrary exchange: any writer task may take any row.
    kArbitrary,
    /// A hash exchange on the table's partition columns when the write spans
    /// more than one partition, else an arbitrary exchange. A hash keeps each
    /// partition's rows together, for fewer files.
    kPartitioned,
  };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(ScaleWriters);

  ScaleWriters scaleWriters{ScaleWriters::kOff};

  /// Uses CompactRow serialization for internal exchanges whose Presto
  /// encoding has at least this many columnar channels.
  int32_t minColumnarChannelsForCompactRow{
      kMinColumnarChannelsForCompactRowDefault};

  /// Maximum estimated size of redundant literal copies in a Project. Above
  /// this limit, the optimizer extracts the literal into a lower Project for
  /// reuse.
  int64_t maxDuplicatedLiteralBytes{kMaxDuplicatedLiteralBytesDefaultValue};

  /// Enable using connector-provided table statistics for cardinality
  /// estimation.
  bool useFilteredTableStats{kUseFilteredTableStatsDefault};

  /// Disable cost-based join order selection: join tables in the order they
  /// appear in the query, and keep each join's written sides. One exception: an
  /// inner join without keys takes an input of at most one row as its build
  /// side when its other input may have more rows, as in cost-based order.
  bool syntacticJoinOrder{kSyntacticJoinOrderDefault};

  /// A keyed join's build side is eligible for broadcast only if its estimated
  /// size (rows × row width) is at most this many bytes, so a broadcast copy
  /// fits in each worker's memory. Configured as a capacity string ("100MB",
  /// "1GB"); "0B" disables broadcast for keyed joins. A join with no
  /// partitioned distributed shape may still broadcast: a keyless join, or an
  /// IN / NOT IN whose correlation has no equality.
  int64_t broadcastSizeLimit{kBroadcastSizeLimitDefaultBytes};

  /// Maximum number of connected-subgraph/complement pairs the DPhyp join
  /// enumerator evaluates before falling back to greedy (GOO) ordering. Bounds
  /// worst-case planning time on dense join graphs (e.g. same-key N-way joins,
  /// which equality-transitivity closure turns into cliques). 0 means
  /// unlimited.
  int32_t dphypEnumerationBudget{kDphypEnumerationBudgetDefault};

  /// Bounds a recursion that has no bound of its own, such as a SQL recursive
  /// CTE. The query fails if the recursion has not converged within this many
  /// iterations. Shapes that carry their own bound set it per node instead.
  /// Must be at least 1.
  int32_t recursionLimit{kRecursionLimitDefault};

  /// When true, connectors skip side effects in createTable() and
  /// beginWrite(). Used for EXPLAIN queries.
  bool explain{false};

  /// Constructs options from session property name-value pairs.
  /// Keys are unqualified property names (e.g., "syntactic_join_order").
  /// Missing keys use struct defaults.
  static OptimizerOptions from(
      const folly::F14FastMap<std::string, std::string>& properties);

  /// Returns metadata for all optimizer session properties. Defaults
  /// reflect config-file overrides when provided at construction.
  std::vector<velox::config::ConfigProperty> properties() const override {
    return properties_;
  }
  std::string normalize(std::string_view name, std::string_view value)
      const override;

 private:
  std::vector<velox::config::ConfigProperty> properties_;
};

} // namespace facebook::axiom::optimizer

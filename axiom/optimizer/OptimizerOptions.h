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
#include <algorithm>
#include <cstdint>
#include <unordered_map>

#include "axiom/common/SchemaTableName.h"
#include "velox/common/config/ConfigProvider.h"

namespace facebook::axiom::optimizer {

struct OptimizerOptions : public velox::config::ConfigProvider {
  /// Bit masks for use in 'traceFlags'.
  static constexpr uint32_t kRetained = 1;
  static constexpr uint32_t kExceededBest = 2;
  static constexpr uint32_t kSample = 4;
  static constexpr uint32_t kPreprocess = 8;

  // Property name constants.
  static constexpr std::string_view kSampleJoins = "sample_joins";
  static constexpr std::string_view kSampleFilters = "sample_filters";
  static constexpr std::string_view kUseFilteredTableStats =
      "use_filtered_table_stats";
  static constexpr std::string_view kPushdownSubfields = "pushdown_subfields";
  static constexpr std::string_view kAllMapsAsStruct = "all_maps_as_struct";
  static constexpr std::string_view kSyntacticJoinOrder =
      "syntactic_join_order";
  static constexpr std::string_view kAlwaysPlanPartialAggregation =
      "always_plan_partial_aggregation";
  static constexpr std::string_view kEnableReducingExistences =
      "enable_reducing_existences";
  static constexpr std::string_view kParallelProjectWidth =
      "parallel_project_width";
  static constexpr std::string_view kGreedyJoinThreshold =
      "greedy_join_threshold";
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
  static constexpr std::string_view kTraceFlags = "trace_flags";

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
  static constexpr int32_t kParallelProjectWidthDefault = 1;
  static constexpr int32_t kGreedyJoinThresholdDefault = 5;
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
  static constexpr bool kPushdownSubfieldsDefault = false;
  static constexpr bool kAllMapsAsStructDefault = false;
  static constexpr bool kSampleJoinsDefault = false;
  static constexpr bool kSampleFiltersDefault = false;
  static constexpr bool kUseFilteredTableStatsDefault = true;
  static constexpr bool kEnableReducingExistencesDefault = true;
  static constexpr uint32_t kTraceFlagsDefault = 0;
  static constexpr bool kSyntacticJoinOrderDefault = false;
  static constexpr bool kAlwaysPlanPartialAggregationDefault = false;
  // TODO: Set kScaleWritersDefault to true after verification testing.
  static constexpr bool kScaleWritersDefault = false;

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

  /// Parallelizes independent projections over this many threads. 1 means no
  /// parallel projection.
  int32_t parallelProjectWidth{kParallelProjectWidthDefault};

  /// Produces skyline subfield sets of complex type columns as top level
  /// columns in table scan. v1 only: v2 always pushes subfields down.
  bool pushdownSubfields{kPushdownSubfieldsDefault};

  /// Makes all maps for which a known subset of keys is accessed to
  /// be projected out as structs. v1 only: v2 reads the subfields where they
  /// stand and produces no derived columns.
  bool allMapsAsStruct{kAllMapsAsStructDefault};

  /// Map from table name to list of map columns to be read as structs unless
  /// the whole map is accessed as a map. v1 only, as for 'allMapsAsStruct'.
  folly::F14FastMap<std::string, std::vector<std::string>> mapAsStruct;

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
  /// Bucketed stages keep the bucket count. v2 only.
  int32_t hashPartitionCount{kHashPartitionCountDefault};

  /// Tasks a hash-partitioned stage runs given 'numWorkers' available:
  /// 'hashPartitionCount' capped by 'numWorkers', or 'numWorkers' when unset.
  int32_t hashStageTasks(int32_t numWorkers) const {
    return hashPartitionCount > 0 ? std::min(hashPartitionCount, numWorkers)
                                  : numWorkers;
  }

  /// Plans scaled writers. A write into a layout without partition columns
  /// gets a writer stage of its own, and the runtime may add writer tasks
  /// while the write runs. v2 only.
  bool scaleWriters{kScaleWritersDefault};

  /// Uses CompactRow serialization for internal exchanges whose Presto
  /// encoding has at least this many columnar channels.
  int32_t minColumnarChannelsForCompactRow{
      kMinColumnarChannelsForCompactRowDefault};

  /// Maximum estimated size of redundant literal copies in a Project. Above
  /// this limit, v2 extracts the literal into a lower Project for reuse.
  int64_t maxDuplicatedLiteralBytes{kMaxDuplicatedLiteralBytesDefaultValue};

  /// Enable join order sampling during optimization.
  bool sampleJoins{kSampleJoinsDefault};

  /// Enable filter selectivity sampling during optimization.
  bool sampleFilters{kSampleFiltersDefault};

  /// Enable using connector-provided table statistics for cardinality
  /// estimation.
  bool useFilteredTableStats{kUseFilteredTableStatsDefault};

  /// Enable reducing semi joins.
  bool enableReducingExistences{kEnableReducingExistencesDefault};

  /// Produce trace of plan candidates.
  uint32_t traceFlags{kTraceFlagsDefault};

  /// Disable cost-based join order selection: join tables in the order they
  /// appear in the query, and keep each join's written sides. One exception in
  /// v2: an inner join without keys takes an input of at most one row as its
  /// build side when its other input may have more rows, as in cost-based
  /// order. v1 instead moves an eligible global aggregation that no ON
  /// condition reads to just before the first filter that reads it, or after
  /// all the tables otherwise.
  bool syntacticJoinOrder{kSyntacticJoinOrderDefault};

  /// Use a greedy join-order search instead of exhaustive enumeration when
  /// a single query block contains at least this many joined tables.
  int32_t greedyJoinThreshold{kGreedyJoinThresholdDefault};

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

  /// Disable cost-based decision re: whether to split an aggregation into
  /// partial + final or not.
  bool alwaysPlanPartialAggregation{kAlwaysPlanPartialAggregationDefault};

  /// When true, connectors skip side effects in createTable() and
  /// beginWrite(). Used for EXPLAIN queries.
  bool explain{false};

  /// Constructs options from session property name-value pairs.
  /// Keys are unqualified property names (e.g., "sample_joins").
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

  bool isMapAsStruct(const SchemaTableName& tableName, std::string_view column)
      const {
    if (allMapsAsStruct) {
      return true;
    }
    // TODO: Handle tables from different schemas properly. Currently, the
    // mapAsStruct config is keyed by bare table name which is ambiguous across
    // schemas.
    auto it = mapAsStruct.find(tableName.table);
    if (it == mapAsStruct.end()) {
      return false;
    }
    return std::find(it->second.begin(), it->second.end(), column) !=
        it->second.end();
  }

 private:
  std::vector<velox::config::ConfigProperty> properties_;
};

} // namespace facebook::axiom::optimizer

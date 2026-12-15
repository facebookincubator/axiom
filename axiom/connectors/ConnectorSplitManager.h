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

#include <folly/coro/Task.h>
#include <velox/connectors/Connector.h>
#include <optional>
#include "axiom/connectors/ConnectorReadHandle.h"
#include "axiom/connectors/ConnectorSession.h"

namespace facebook::axiom::connector {

class PartitionType;

/// Wraps a Velox ConnectorSplit with optional placement metadata.
/// remotePartition is a hard within-query routing constraint for grouped
/// execution: splits with the same remotePartition are routed to the same
/// task. affinityId is a soft cross-query affinity hint: schedulers prefer to
/// route splits with the same affinityId to the same task, but may choose
/// another task for load balancing. groupId carries the raw bucket id of a
/// split from a bucketed table, independent of grouped execution. When both
/// are present, grouped-execution routing through remotePartition takes
/// precedence over affinityId.
struct Split {
  /// The underlying Velox connector split.
  std::shared_ptr<velox::connector::ConnectorSplit> connectorSplit;

  /// Remote partition for bucketed routing. This is a number in
  /// [0, numRemotePartitions), where numRemotePartitions is the
  /// Stage's numRemotePartitions the split is read by. Splits
  /// sharing a remotePartition are routed to the same task; the scheduler
  /// must obey this decision. Absent means any task may handle this split.
  std::optional<int32_t> remotePartition{std::nullopt};

  /// Stable connector-generated affinity ID for split affinity. Connectors
  /// that support split affinity must generate the same ID for repeated reads
  /// of the same physical split input. Different physical splits may share an
  /// affinityId; such collisions only cause them to share a preferred task. If
  /// unset, no affinityId-based placement hint is available for this split.
  std::optional<int64_t> affinityId{std::nullopt};

  /// Bucket id of this split when the underlying table is bucketed. Unlike
  /// remotePartition, this is populated whenever the connector knows the
  /// bucket, even when no PartitionType was passed for grouped execution.
  /// Under grouped execution it is normalized to the bucket count selected
  /// by the supplied partitionType. Absent for non-bucketed tables.
  std::optional<int32_t> groupId{std::nullopt};
};

/// A batch of splits returned by SplitSource::co_getSplits.
struct SplitBatch {
  std::vector<Split> splits;

  /// True when there are no more splits to return.
  bool noMoreSplits{false};
};

/// Enumerates splits. The table and partitions to cover are given to
/// ConnectorSplitManager. Callers must invoke co_close() when done consuming
/// splits, before the SplitSource is destroyed. co_close() releases background
/// resources and waits for any in-flight work to complete.
class SplitSource {
 public:
  SplitSource() = default;
  SplitSource(const SplitSource&) = delete;
  SplitSource& operator=(const SplitSource&) = delete;
  SplitSource(SplitSource&&) = delete;
  SplitSource& operator=(SplitSource&&) = delete;

  virtual ~SplitSource() {
    VELOX_CHECK(
        closed_, "co_close() must be called before destroying SplitSource");
  }

  /// Returns up to 'maxSplitCount' splits, or fewer if the source is
  /// exhausted. Sets SplitBatch::noMoreSplits when no further splits remain.
  virtual folly::coro::Task<SplitBatch> co_getSplits(
      uint32_t maxSplitCount) = 0;

  /// Close the split source and interrupt all background activity.
  /// Must be called exactly once before the SplitSource is destroyed.
  folly::coro::Task<void> co_close() noexcept {
    if (closed_) {
      co_return;
    }
    co_await co_closeImpl();
    closed_ = true;
  }

 protected:
  virtual folly::coro::Task<void> co_closeImpl() noexcept {
    co_return;
  }

 private:
  bool closed_{false};
};

/// Describes a single partition of a TableLayout. A TableLayout has at least
/// one partition, even if it has no partitioning columns.
class PartitionHandle {
 public:
  virtual ~PartitionHandle() = default;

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

using PartitionHandlePtr = std::shared_ptr<const PartitionHandle>;

class ConnectorSplitManager {
 public:
  virtual ~ConnectorSplitManager() = default;

  /// Returns a list of all partitions that match the filters in
  /// 'readHandle'. A non-partitioned table returns one partition. 'evaluator'
  /// is owned and configured by the query engine, remains valid for this call,
  /// and must not be retained by the connector.
  virtual folly::coro::Task<std::vector<PartitionHandlePtr>> co_listPartitions(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      velox::core::ExpressionEvaluator& evaluator) = 0;

  /// Returns a SplitSource that covers the contents of 'partitions'. The set
  /// of partitions is exposed separately so that the caller may process them
  /// in a specific order or distribute them to specific nodes in a cluster.
  /// Split enumeration outlives this call, so only the connector can time it:
  /// implementations record their own metrics (e.g., file listing, Metastore
  /// RPCs) through ConnectorSession::statsWriter().
  ///
  /// When 'partitionType' is non-null, the connector tags each emitted Split
  /// with a remotePartition in [0, partitionType->numPartitions()). Pass
  /// 'nullptr' for the non-bucketed case.
  ///
  /// When 'samplePercentage' is set (TABLESAMPLE SYSTEM), the source emits each
  /// split with that probability, in the open interval (0, 100); the caller
  /// handles the 0 and 100 endpoints. The sampling happens during split
  /// enumeration so unselected splits are never produced. A connector that does
  /// not support sampling must fail rather than ignore it.
  virtual std::shared_ptr<SplitSource> getSplitSource(
      const ConnectorSessionPtr& session,
      const ConnectorReadHandlePtr& readHandle,
      const std::vector<PartitionHandlePtr>& partitions,
      const std::shared_ptr<PartitionType>& partitionType,
      std::optional<double> samplePercentage) = 0;
};

} // namespace facebook::axiom::connector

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

#include <cstdint>

#include "axiom/common/Enums.h"
#include "axiom/optimizer/PlanObject.h"
#include "axiom/optimizer/QueryGraph.h"
#include "axiom/optimizer/Schema.h"

/// Physical-property types for the optimizer: the per-operator output ordering,
/// grouping, uniqueness, and partitioning that cost-based planning derives on
/// each physical candidate and the property-aware memo keys on. This header
/// declares the data shapes only; per-operator derivation and the satisfaction
/// / shuffle-cost queries live alongside the memo that consumes them.
///
/// The model splits properties by how they behave under distribution:
///   - per-driver local: ordering and grouping (`DriverOrder`),
///   - distribution: two independent partitioning slots, global and driver
///     (`Partitioning` with a `PropertyScope`),
///   - relation-level: uniqueness.
namespace facebook::axiom::optimizer {

/// Scope at which a property holds. The two runtime levels distributed
/// execution distinguishes: across tasks (`kGlobal`) and across drivers within
/// one task (`kDriver`).
///
/// The scope's algebra differs by property:
///   - Partitioning carries two *independent* slots, one per scope — global
///     partitioned does not imply driver partitioned (a remote hash exchange
///     feeds drivers round-robin), so both are tracked.
///   - Uniqueness is a *lattice*: global uniqueness implies driver (per-driver)
///     uniqueness but not the reverse, so a key is kept only at the widest
///     scope at which it holds.
enum class PropertyScope : uint8_t {
  kGlobal,
  kDriver,
};

AXIOM_DECLARE_ENUM_NAME(PropertyScope);

/// Kind of data partitioning.
enum class PartitionKind : uint8_t {
  /// No specific partitioning is guaranteed.
  kUnspecified,
  /// Partitioned on `keys` using `partitionType` (connector-specific) or
  /// standard Velox hash when `partitionType` is null. At driver scope with a
  /// null `partitionType`, the placement need not come from a hash; consumers
  /// rely only on rows with equal `keys` sharing a driver.
  kPartitioned,
  /// All rows on one partition (single task, or single driver at driver scope).
  kGather,
  /// Every consumer receives a full copy.
  kBroadcast,
  /// Arbitrary / round-robin assignment.
  kArbitrary,
};

AXIOM_DECLARE_ENUM_NAME(PartitionKind);

/// Partitioning of a relation's rows at one scope. The same concept serves both
/// the global (across-tasks) and driver (across-drivers) levels; `scope` says
/// which. A `PhysicalProperties` carries one `Partitioning` per scope, and the
/// two are independent.
///
/// Invariants:
///   - `keys` is non-empty exactly when `kind == kPartitioned`.
///   - `orderKeys` and `orderTypes` have equal size and are non-empty only for
///     an order-preserving `kGather` (see `gatherMerge`).
///   - `partitionType` is non-null only for connector `kPartitioned`; null
///     means standard Velox hash partitioning, or at driver scope any
///     placement that keeps equal `keys` on one driver.
///   - `replicateNullsAndAny` is valid only for global `kPartitioned`.
///   - As a requirement a consumer states, `keys` and `orderKeys` may be any
///     expression. On the `Partitioning` an `Exchange` carries they must be
///     columns the exchange's input produces: whoever places the shuffle
///     materializes an expression key first, so the value is computed once
///     below the shuffle and read as a column above it (see
///     `PrecomputeProjections::materializeKeys`).
struct Partitioning {
  /// A partition function shared by compatible partitionings. A null
  /// `connectorType` denotes standard hash partitioning.
  struct CommonType {
    /// Connector partition function, or null for standard hash.
    const connector::PartitionType* connectorType;
  };

  PartitionKind kind{PartitionKind::kUnspecified};

  /// Connector-specific partition function, or null for standard Velox hash.
  /// Lifetime is managed externally: a layout-owned type lives for the
  /// connector's lifetime, one derived during planning (scaleDown, copartition)
  /// is owned by `QueryGraphContext`.
  const connector::PartitionType* partitionType{nullptr};

  /// Partition keys; empty unless `kind == kPartitioned`.
  ExprVector keys;

  /// Sort keys and their orders that an order-preserving gather merges on
  /// (lowered to a Velox `MergeExchange`). Non-empty only for a `kGather`
  /// produced by `gatherMerge`; empty for a plain gather.
  ExprVector orderKeys;
  OrderTypeVector orderTypes;

  PropertyScope scope{PropertyScope::kGlobal};

  /// When true, the partitioned output replicates null-keyed rows (and one
  /// arbitrary row) to every partition. Required on the existence side of a
  /// null-aware anti/semi join (NOT IN / IN) so a null key reaches all probe
  /// partitions; otherwise NOT IN wrongly admits rows.
  bool replicateNullsAndAny{false};

  bool operator==(const Partitioning&) const = default;

  bool is(PartitionKind other) const {
    return kind == other;
  }

  /// True for a partitioning across tasks.
  bool isGlobal() const {
    return scope == PropertyScope::kGlobal;
  }

  /// True if an exchange by this partitioning can have flexible consumers:
  /// any number of tasks, each reading any group of partitions or part of
  /// one. A global arbitrary or partitioned exchange can.
  bool allowsFlexibleConsumers() const {
    return isGlobal() &&
        (is(PartitionKind::kArbitrary) || is(PartitionKind::kPartitioned));
  }

  /// True for a partitioning across the drivers of a task.
  bool isDriver() const {
    return scope == PropertyScope::kDriver;
  }

  /// Returns the number of tasks in the stage whose rows have this
  /// partitioning: one for gather, the connector partition count for bucketed
  /// data, `hashStageTasks` for standard hash, and `numWorkers` otherwise.
  int32_t numStageTasks(int32_t numWorkers, int32_t hashStageTasks) const;

  /// No partitioning guarantee at `scope`.
  static Partitioning unspecified(PropertyScope scope) {
    return Partitioning{.scope = scope};
  }

  /// A copy without the merge order (`orderKeys` / `orderTypes`). The merge
  /// order belongs to the gather-merge exchange that produced it; an operator
  /// that inherits a distribution without being that exchange keeps the kind
  /// and keys but not the order (which, if preserved, is carried as a local
  /// property).
  Partitioning dropOrder() const {
    Partitioning result = *this;
    result.orderKeys = {};
    result.orderTypes = {};
    return result;
  }

  /// A standard hash partitioning on `keys` at `scope`. Set
  /// `replicateNullsAndAny` for the global existence side of a null-aware
  /// anti/semi join.
  static Partitioning hash(
      PropertyScope scope,
      const ExprVector& keys,
      bool replicateNullsAndAny = false);

  /// A hash partitioning on `keys` at `scope` using a connector partition
  /// function.
  static Partitioning connectorHash(
      PropertyScope scope,
      const ExprVector& keys,
      const connector::PartitionType* partitionType);

  /// Returns the partition function a union of `left` and `right` retains, or
  /// nullopt when the inputs cannot share a partitioning. The result may use a
  /// coarser width than either input.
  static std::optional<CommonType> commonUnionPartitionType(
      const connector::PartitionType* left,
      const connector::PartitionType* right);

  /// Returns the partition function two join inputs share at their current
  /// widths, or nullopt when keeping both inputs would not co-partition them.
  static std::optional<CommonType> commonJoinPartitionType(
      const connector::PartitionType* left,
      const connector::PartitionType* right);

  /// A gather at `scope` (all rows on one task or one driver).
  static Partitioning gather(PropertyScope scope);

  /// A gather at `scope` that merges sorted input streams.
  static Partitioning gatherMerge(
      PropertyScope scope,
      const ExprVector& orderKeys,
      const OrderTypeVector& orderTypes);

  /// A global broadcast (every task receives a full copy) partitioning.
  static Partitioning globalBroadcast();

  /// The partitioning that gives every task of the stage whose rows are
  /// `consumer` a full copy: a gather when that stage runs on one task, a
  /// broadcast otherwise.
  static Partitioning globalReplicatedTo(const Partitioning& consumer);

  /// Arbitrary (round-robin / shared-pool) assignment at `scope`.
  static Partitioning arbitrary(PropertyScope scope);

  /// True when this co-locates rows that agree on `columns` — i.e. it
  /// hash-partitions on a subset of `columns`, so every group of equal
  /// `columns` is wholly within one partition and an aggregation grouping on
  /// `columns` needs no repartition. Not a co-partition test for joins: those
  /// must align corresponding keys across both inputs, so use `sameClassAs`.
  bool coLocates(const ExprVector& columns) const;

  /// True when this is the same class as `other` — same kind, connector
  /// function, and keys in order. Like `coLocates`, a pure class test: scope is
  /// fixed by the containing slot, so it is not compared. Two `kUnspecified`
  /// partitionings are the same class.
  bool sameClassAs(const Partitioning& other) const;

  /// True when this is connector-bucketed (`kPartitioned` with a non-null
  /// `partitionType`) on exactly `otherKeys` — same expressions in the same
  /// order. False for empty `otherKeys`.
  bool isBucketedOn(const ExprVector& otherKeys) const;

  /// True when this is bucketed on `otherKeys` (see `isBucketedOn`) with a
  /// partitioning whose rows can be written to an equal or finer `targetType`
  /// with exactly one writer per target bucket.
  bool satisfiesWritePartitioning(
      const ExprVector& otherKeys,
      const connector::PartitionType& targetType) const;

 private:
  /// Returns the cached partition function shared by `left` and `right`, or
  /// nullopt when they cannot be paired.
  static std::optional<CommonType> commonPartitionType(
      const connector::PartitionType* left,
      const connector::PartitionType* right);
};

/// Kind of a driver order entry.
enum class DriverOrderKind : uint8_t {
  /// Rows with equal `columns` are contiguous (not necessarily ordered) within
  /// a driver. Equal keys may occur on multiple drivers.
  kGrouped,
  /// Rows ordered within each driver by `columns`, outermost key first, with
  /// the direction of each given by the matching entry in `orders`. Equal keys
  /// may occur on multiple drivers.
  kSorted,
};

AXIOM_DECLARE_ENUM_NAME(DriverOrderKind);

/// One entry of a relation's driver order: how each driver's stream is grouped
/// or sorted. Each entry holds on its own across the whole stream. For example,
/// a join whose probe side is `[Sorted(x)]` with unique key `u` outputs
/// `[Sorted(x), Grouped(u)]`: ordered by `x`, and each probe row's matches
/// contiguous. A relation sorted within each group of another key, such as a
/// window's output, has no representation here.
///
/// A `kGrouped` entry uses `columns` alone (the grouped set; order among its
/// members is irrelevant) and leaves `orders` empty. A `kSorted` entry uses
/// both in parallel: `columns` are the sort keys outermost first, and
/// `orders[i]` is the direction of `columns[i]`.
///
/// Driver order describes each driver's stream on its own and says nothing
/// about which driver a row is on; co-location comes from partitioning,
/// global uniqueness and colocated sets (see `PhysicalProperties::coLocates`).
/// Equality is grouping equality: NULL equals NULL.
///
/// The static methods build and read a relation's whole driver order, a vector
/// of entries.
struct DriverOrder {
  DriverOrderKind kind{DriverOrderKind::kGrouped};
  ColumnVector columns;
  OrderTypeVector orders;

  /// Returns the entries of `keys` whose equal values `driverOrder` keeps
  /// contiguous within each driver: the most found in any one entry, which is
  /// the leading columns of a `Sorted` entry that are in `keys`, or all of a
  /// `Grouped` entry whose columns are all in `keys`. Empty when none are.
  static ExprVector groupedKeys(
      const QGVector<DriverOrder>& driverOrder,
      const ExprVector& keys);

  /// Returns a single `Sorted` entry over the leading run of `keys` that are
  /// columns, paired with their `orderTypes`. A computed sort key is not an
  /// output column, so it and every key after it are dropped. Empty when the
  /// first key is not a column.
  static QGVector<DriverOrder> sorted(
      const ExprVector& keys,
      const OrderTypeVector& orderTypes);

  /// Returns the driver order of an exchange's output: an order-preserving
  /// gather keeps the merged sort order of `partitioning`; every other
  /// exchange interleaves rows and keeps none.
  static QGVector<DriverOrder> afterExchange(const Partitioning& partitioning);
};

/// A relation's driver order: every entry that holds for it.
using DriverOrderVector = QGVector<DriverOrder>;

/// The physical properties of one relation — the output of per-operator
/// derivation and the value the property-aware memo compares. Bundles the three
/// property categories.
///
/// Each property comes once per scope (see `PropertyScope`):
/// `globalPartition.scope == kGlobal` and `driverPartition.scope == kDriver`.
///
/// A unique key is a set of columns that determines the row: no two rows agree
/// on all of them, with NULL equal to NULL, so at most one row has a NULL key.
/// The empty set means at most one row.
struct PhysicalProperties {
  /// How rows are spread across tasks.
  Partitioning globalPartition{.scope = PropertyScope::kGlobal};

  /// How each task's rows are spread across its drivers.
  Partitioning driverPartition{.scope = PropertyScope::kDriver};

  /// Per-driver orderings and groupings; each entry holds on its own.
  DriverOrderVector driverOrder;

  /// Unique keys across the relation. A broadcast relation keeps them: each
  /// task holds a full copy, unique within the copy.
  QGVector<PlanObjectSet> globalUnique;

  /// Keys unique within each driver but not across the relation. A global key
  /// is unique within each driver too, and is not repeated here.
  QGVector<PlanObjectSet> driverUnique;

  /// Column sets whose equal values are on one task, though they repeat: every
  /// row with a given value descends from one row of a relation unique on the
  /// set, through operators that keep a row's outputs on that row's task. Never
  /// holds the empty set. Empty for a replicated relation, whose rows repeat on
  /// every task. Not a partitioning: two relations colocated on their join keys
  /// are not co-partitioned.
  QGVector<PlanObjectSet> globalColocated;

  /// Returns true when the partitioning at `scope` or global uniqueness
  /// guarantees equal `keys` occur on one task (`kGlobal`) or one driver
  /// (`kDriver`); at `kGlobal`, a colocated set does too. Empty `keys` asks
  /// whether all rows are on one task or driver. A broadcast puts a copy of
  /// every row on every task, so global uniqueness does not place a key on one
  /// task.
  bool coLocates(PropertyScope scope, const ExprVector& keys) const;

  /// Returns the entries of `keys` whose equal values are contiguous within
  /// each driver. All of `keys` when every column of some unique key is in
  /// `keys`, since each driver then has at most one row per key. Otherwise the
  /// most of `keys` that any one `driverOrder` entry keeps contiguous (see
  /// `DriverOrder::groupedKeys`).
  ExprVector preGroupedKeys(const ExprVector& keys) const;

  /// Returns `driverOrder` plus a `Grouped` entry for each unique key. Holds
  /// for these rows, where each unique key value is one row, and for a join's
  /// output when these rows are its probe side and the join keeps them, since
  /// the join emits each probe row's matches contiguously.
  DriverOrderVector probeDriverOrder() const;

  /// Checks the invariant that these properties are expressed over the node's
  /// own `outputColumns`. A partitioning's keys and merge order may be computed
  /// expressions (the partition function's input), but every column they depend
  /// on must be an output column, so the partitioning is evaluable here.
  /// Local-property columns, unique keys and colocated sets must themselves be
  /// output columns. Fails (`VELOX_CHECK`) on violation. Called by the `Node`
  /// base constructor.
  void checkReferencesColumns(const PlanObjectSet& outputColumns) const;
};

} // namespace facebook::axiom::optimizer

AXIOM_ENUM_FORMATTER(facebook::axiom::optimizer::PropertyScope);
AXIOM_ENUM_FORMATTER(facebook::axiom::optimizer::PartitionKind);

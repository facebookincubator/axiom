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

#include "axiom/optimizer/Node.h"

#include <algorithm>
#include <optional>
#include <ranges>
#include <type_traits>

#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/JoinCondition.h"
#include "axiom/optimizer/JoinPartitioning.h"
#include "axiom/optimizer/NodePrinter.h"
#include "axiom/optimizer/NodeRewriter.h"
#include "axiom/optimizer/NodeVisitor.h"
#include "axiom/optimizer/Schema.h"
#include "axiom/optimizer/TableAccessHandle.h"
#include "velox/common/base/BitUtil.h"

namespace facebook::axiom::optimizer {

namespace {
const auto& nodeTypeNames() {
  static const folly::F14FastMap<NodeType, std::string_view> kNames = {
      {NodeType::kScan, "Scan"},
      {NodeType::kFilter, "Filter"},
      {NodeType::kProject, "Project"},
      {NodeType::kLimit, "Limit"},
      {NodeType::kSort, "Sort"},
      {NodeType::kTopN, "TopN"},
      {NodeType::kAggregate, "Aggregate"},
      {NodeType::kGroupId, "GroupId"},
      {NodeType::kMarkDistinct, "MarkDistinct"},
      {NodeType::kValues, "Values"},
      {NodeType::kUnnest, "Unnest"},
      {NodeType::kUnionAll, "UnionAll"},
      {NodeType::kJoin, "Join"},
      {NodeType::kIndexLookupJoin, "IndexLookupJoin"},
      {NodeType::kWindow, "Window"},
      {NodeType::kInference, "Inference"},
      {NodeType::kPythonCall, "PythonCall"},
      {NodeType::kRowNumber, "RowNumber"},
      {NodeType::kTopNRowNumber, "TopNRowNumber"},
      {NodeType::kApply, "Apply"},
      {NodeType::kEnforceSingleRow, "EnforceSingleRow"},
      {NodeType::kAssignUniqueId, "AssignUniqueId"},
      {NodeType::kEnforceDistinct, "EnforceDistinct"},
      {NodeType::kObserve, "Observe"},
      {NodeType::kExchange, "Exchange"},
      {NodeType::kTableWrite, "TableWrite"},
      {NodeType::kFixedPoint, "FixedPoint"},
      {NodeType::kWorkingTable, "WorkingTable"},
      {NodeType::kInvariantTable, "InvariantTable"},
      {NodeType::kInvariantHashJoin, "InvariantHashJoin"},
      {NodeType::kRepeat, "Repeat"},
      {NodeType::kVectorSearch, "VectorSearch"},
  };
  return kNames;
}

const auto& workingTableReadModeNames() {
  static const folly::F14FastMap<WorkingTableReadMode, std::string_view>
      kNames = {
          {WorkingTableReadMode::kLatestDelta, "latestDelta"},
          {WorkingTableReadMode::kAccumulated, "accumulated"},
      };
  return kNames;
}

const auto& placementNames() {
  static const folly::F14FastMap<Placement, std::string_view> kNames = {
      {Placement::kUnplaced, "unplaced"},
      {Placement::kDistributed, "distributed"},
      {Placement::kSingleTask, "singleTask"},
      {Placement::kOneDriverPerTask, "oneDriverPerTask"},
      {Placement::kSingleThread, "singleThread"},
  };
  return kNames;
}

const auto& fixedPointModeNames() {
  static const folly::F14FastMap<FixedPointMode, std::string_view> kNames = {
      {FixedPointMode::kAppend, "append"},
      {FixedPointMode::kReplace, "replace"},
  };
  return kNames;
}

const auto& repeatSelectionKindNames() {
  static const folly::F14FastMap<Repeat::Selection::Kind, std::string_view>
      kNames = {
          {Repeat::Selection::Kind::kWalks, "walks"},
          {Repeat::Selection::Kind::kLengths, "lengths"},
      };
  return kNames;
}

const auto& repeatDistinctKindNames() {
  static const folly::F14FastMap<Repeat::Distinct::Kind, std::string_view>
      kNames = {
          {Repeat::Distinct::Kind::kEdges, "edges"},
          {Repeat::Distinct::Kind::kVertices, "vertices"},
      };
  return kNames;
}

const auto& joinKeyShippingNames() {
  static const folly::F14FastMap<Join::KeyShipping, std::string_view> kNames = {
      {Join::KeyShipping::kNone, "none"},
      {Join::KeyShipping::kLeft, "left"},
      {Join::KeyShipping::kRight, "right"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(NodeType, nodeTypeNames);
AXIOM_DEFINE_EMBEDDED_ENUM_NAME(
    Repeat::Selection,
    Kind,
    repeatSelectionKindNames);
AXIOM_DEFINE_EMBEDDED_ENUM_NAME(
    Repeat::Distinct,
    Kind,
    repeatDistinctKindNames);
AXIOM_DEFINE_EMBEDDED_ENUM_NAME(Join, KeyShipping, joinKeyShippingNames);
AXIOM_DEFINE_ENUM_NAME(WorkingTableReadMode, workingTableReadModeNames);
AXIOM_DEFINE_ENUM_NAME(FixedPointMode, fixedPointModeNames);
AXIOM_DEFINE_ENUM_NAME(Placement, placementNames);

std::vector<Partitioning> Node::globalPartitions(
    std::span<const NodeCP> nodes) {
  std::vector<Partitioning> partitions;
  partitions.reserve(nodes.size());
  for (NodeCP node : nodes) {
    partitions.push_back(node->physicalProperties().globalPartition);
  }
  return partitions;
}

Node::Node(NodeType nodeType, ColumnVector outputColumns, Properties properties)
    : PlanObject(PlanType::kV2Node),
      nodeType_(nodeType),
      outputColumns_(std::move(outputColumns)),
      properties_(std::move(properties)) {
  const auto columns = PlanObjectSet::fromObjects(outputColumns_);
  std::visit(
      [&](const auto& nodeProperties) {
        nodeProperties.checkReferencesColumns(columns);
      },
      properties_);
}

const PhysicalProperties& Node::physicalProperties() const {
  VELOX_CHECK(placed(), "Node is not placed yet: {}", nodeTypeName());
  return std::get<PhysicalProperties>(properties_);
}

const RelationalProperties& Node::relationalProperties() const {
  VELOX_CHECK(!placed(), "Node is already placed: {}", nodeTypeName());
  return std::get<RelationalProperties>(properties_);
}

std::string Node::toString() const {
  return NodePrinter::toText(this);
}

namespace {

// True when the inputs are placed. Skips absent inputs.
bool placedInputs(std::span<const NodeCP> inputs) {
  std::optional<bool> placed;
  for (NodeCP input : inputs) {
    if (input == nullptr) {
      continue;
    }
    VELOX_CHECK(
        !placed.has_value() || *placed == input->placed(),
        "Node inputs disagree on placement");
    placed = input->placed();
  }
  VELOX_CHECK(placed.has_value(), "Node has no inputs");
  return *placed;
}

// Properties of a node over 'inputs': 'physical()' when the inputs are placed,
// 'relational()' otherwise.
template <typename Physical, typename Relational>
Node::Properties derivedProperties(
    std::initializer_list<NodeCP> inputs,
    Physical&& physical,
    Relational&& relational) {
  if (placedInputs({inputs.begin(), inputs.size()})) {
    return physical();
  }
  return relational();
}

// Properties of a node that exists only in a placed plan.
template <typename Physical>
Node::Properties placedProperties(
    std::initializer_list<NodeCP> inputs,
    Physical&& physical) {
  VELOX_CHECK(
      placedInputs({inputs.begin(), inputs.size()}),
      "Node requires placed inputs");
  return physical();
}

// The relational properties of a node that emits a subset of 'input''s rows,
// with its columns or more.
RelationalProperties subsetRelational(NodeCP input) {
  return {.unique = input->relationalProperties().unique};
}

// The relational properties of a node that emits each of 'input''s rows once,
// with its columns or more.
RelationalProperties sameRowsRelational(NodeCP input) {
  return input->relationalProperties();
}

// A relation of exactly one row, which is unique on the empty set.
RelationalProperties singleRowRelational() {
  return {.unique = {PlanObjectSet{}}, .singleRow = true};
}

bool onOneTask(Placement placement) {
  return placement == Placement::kSingleTask ||
      placement == Placement::kSingleThread;
}

bool onOneDriverPerTask(Placement placement) {
  return placement == Placement::kOneDriverPerTask ||
      placement == Placement::kSingleThread;
}

// The properties of a leaf with the relational properties 'relational':
// 'physical()' when PlanPhysical placed it, with the unique keys of
// 'relational' as its global keys and the partitioning one task or one driver
// per task implies; 'relational' otherwise.
template <typename Physical>
Node::Properties leafProperties(
    Placement placement,
    Physical&& physical,
    RelationalProperties relational) {
  if (placement == Placement::kUnplaced) {
    return relational;
  }
  PhysicalProperties properties = physical();
  properties.globalUnique = std::move(relational.unique);
  if (onOneTask(placement)) {
    properties.globalPartition = Partitioning::gather(PropertyScope::kGlobal);
  }
  if (onOneDriverPerTask(placement)) {
    properties.driverPartition = Partitioning::gather(PropertyScope::kDriver);
  }
  return properties;
}

} // namespace

NodeCP FOLLY_NULLABLE
Node::findFirstNode(NodeCP root, const std::function<bool(NodeCP)>& predicate) {
  VELOX_CHECK_NOT_NULL(root);
  if (predicate(root)) {
    return root;
  }
  for (NodeCP input : root->inputs()) {
    if (NodeCP found = findFirstNode(input, predicate)) {
      return found;
    }
  }
  return nullptr;
}

RequiredStates Node::deriveRequiredStates() const {
  RequiredStates states;
  for (NodeCP input : inputs()) {
    for (const auto& [name, read] : input->requiredStates()) {
      auto [it, inserted] = states.emplace(name, read);
      VELOX_CHECK(
          inserted || it->second == read,
          "WorkingTable reads of state {} disagree on columns, key or partitioning",
          name);
    }
  }
  return states;
}

// static
Placement Node::toPlacement(bool oneTask, bool oneDriverPerTask) {
  if (oneTask) {
    return oneDriverPerTask ? Placement::kSingleThread : Placement::kSingleTask;
  }
  return oneDriverPerTask ? Placement::kOneDriverPerTask
                          : Placement::kDistributed;
}

RequiredInputs Node::deriveRequiredInputs() const {
  RequiredInputs uses;
  for (NodeCP input : inputs()) {
    for (const auto& [name, use] : input->requiredInputs()) {
      VELOX_CHECK(
          uses.emplace(name, use).second,
          "A loop input must be used once: {}",
          name);
    }
  }
  return uses;
}

bool Node::deriveHasInlineLeaf() const {
  const auto nodeInputs = inputs();
  if (nodeInputs.empty()) {
    return !is(NodeType::kWorkingTable) && !is(NodeType::kInvariantTable) &&
        !(is(NodeType::kValues) && as<Values>()->cardinality() == 0);
  }
  return std::ranges::any_of(
      nodeInputs, [](NodeCP input) { return input->hasInlineLeaf(); });
}

namespace {

// Per-operator derivation of driver order. Each node computes
// these in its constructor from its already-constructed inputs; distribution
// and relation-level properties are added with their consumers.

// Keeps the driver order expressible over `columns`: a `kGrouped` entry
// survives only if all its columns do; a `kSorted` entry is truncated to its
// leading run of columns in `columns`. A dropped or truncated entry ends the
// list — nothing nested under a broken outer property still holds.
DriverOrderVector projectDriverOrder(
    const DriverOrderVector& driverOrder,
    const PlanObjectSet& columns) {
  DriverOrderVector result;
  for (const DriverOrder& property : driverOrder) {
    if (property.kind == DriverOrderKind::kGrouped) {
      if (!columns.containsAll(property.columns)) {
        break;
      }
      result.push_back(property);
      continue;
    }
    DriverOrder truncated{.kind = DriverOrderKind::kSorted};
    for (size_t i = 0; i < property.columns.size(); ++i) {
      if (!columns.contains(property.columns[i])) {
        break;
      }
      truncated.columns.push_back(property.columns[i]);
      truncated.orders.push_back(property.orders[i]);
    }
    if (truncated.columns.empty()) {
      break;
    }
    const bool full = truncated.columns.size() == property.columns.size();
    result.push_back(std::move(truncated));
    if (!full) {
      break;
    }
  }
  return result;
}

// Keeps an input's driver order expressible over `columns` (see
// `projectDriverOrder`), for a node that emits only a subset of its input.
DriverOrderVector retainedDriverOrder(
    NodeCP input,
    const ColumnVector& columns) {
  return projectDriverOrder(
      input->physicalProperties().driverOrder,
      PlanObjectSet::fromObjects(columns));
}

// Returns no mapping when any key is not projected as a bare column.
std::optional<PlanObjectSet> remapKeySet(
    const PlanObjectSet& keys,
    const ExprVector& sourceExprs,
    const ColumnVector& outputColumns) {
  ColumnVector mapped;
  mapped.reserve(keys.size());
  for (ColumnCP key : keys.toObjects<Column>()) {
    const auto it = std::ranges::find_if(
        sourceExprs, [&](ExprCP expr) { return expr->sameOrEqual(*key); });
    if (it == sourceExprs.end()) {
      return std::nullopt;
    }
    mapped.push_back(outputColumns[it - sourceExprs.begin()]);
  }
  return PlanObjectSet::fromObjects(mapped);
}

// Re-expresses 'keys' on 'outputColumns', which project 'sourceExprs', dropping
// keys that are not projected as bare columns.
QGVector<PlanObjectSet> remapKeySets(
    const QGVector<PlanObjectSet>& keys,
    const ExprVector& sourceExprs,
    const ColumnVector& outputColumns) {
  QGVector<PlanObjectSet> result;
  for (const PlanObjectSet& key : keys) {
    if (auto mapped = remapKeySet(key, sourceExprs, outputColumns)) {
      result.push_back(std::move(*mapped));
    }
  }
  return result;
}

// The column sets whose equal values are on one task: the unique keys and the
// colocated sets, without the empty set. None for a replicated relation, whose
// rows repeat on every task.
QGVector<PlanObjectSet> colocatedSets(const PhysicalProperties& properties) {
  if (properties.globalPartition.is(PartitionKind::kBroadcast) ||
      properties.globalPartition.replicateNullsAndAny) {
    return {};
  }
  QGVector<PlanObjectSet> result;
  for (const auto* sets :
       {&properties.globalUnique, &properties.globalColocated}) {
    for (const PlanObjectSet& set : *sets) {
      if (!set.empty()) {
        result.push_back(set);
      }
    }
  }
  return result;
}

// A projection emits each input row once: it keeps the input's single row and
// the unique keys it projects as bare columns.
RelationalProperties projectRelational(
    NodeCP input,
    const ExprVector& exprs,
    const ColumnVector& outputColumns) {
  const RelationalProperties& inputProperties = input->relationalProperties();
  return {
      .unique = remapKeySets(inputProperties.unique, exprs, outputColumns),
      .singleRow = inputProperties.singleRow,
  };
}

// Keeps an input's partitioning when a node emits only a subset of its input:
// the rows stay on the task they arrived on, so the distribution survives as
// long as every partition key does. A dropped key leaves the output with no
// expressible partitioning.
Partitioning retainedPartition(
    const Partitioning& inputPartition,
    const ColumnVector& columns) {
  Partitioning partition = inputPartition.dropOrder();
  const auto columnSet = PlanObjectSet::fromObjects(columns);
  for (ExprCP key : partition.keys) {
    if (!key->columns().isSubset(columnSet)) {
      return Partitioning::unspecified(inputPartition.scope);
    }
  }
  return partition;
}

// A single `Sorted` property over the leading run of `keys` that are columns,
// paired with their orders. A computed sort key is not an output column, so it
// (and everything after it) is dropped; empty when the first key is not a
// column.
DriverOrderVector sortedDriverOrder(
    const ExprVector& keys,
    const OrderTypeVector& orderTypes) {
  ColumnVector columns;
  OrderTypeVector orders;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!keys[i]->isColumn()) {
      break;
    }
    columns.push_back(keys[i]->as<Column>());
    orders.push_back(orderTypes[i]);
  }
  if (columns.empty()) {
    return {};
  }
  DriverOrderVector result;
  result.push_back(
      {.kind = DriverOrderKind::kSorted,
       .columns = std::move(columns),
       .orders = std::move(orders)});
  return result;
}

// Local ordering an exchange's output carries: an order-preserving gather keeps
// the merged sort order; every other exchange interleaves rows and keeps none.
DriverOrderVector exchangeDriverOrder(const Partitioning& partitioning) {
  if (partitioning.orderKeys.empty()) {
    return {};
  }
  return sortedDriverOrder(partitioning.orderKeys, partitioning.orderTypes);
}

// A single `Grouped` property over `columns` (empty when there are none).
DriverOrderVector groupedDriverOrder(const ColumnVector& columns) {
  if (columns.empty()) {
    return {};
  }
  DriverOrderVector result;
  result.push_back({.kind = DriverOrderKind::kGrouped, .columns = columns});
  return result;
}

// A single `Grouped` property over one column.
DriverOrderVector groupedDriverOrder(ColumnCP column) {
  ColumnVector columns;
  columns.push_back(column);
  return groupedDriverOrder(columns);
}

// A hash join emits each probe row's matches contiguously, preserving grouping
// by every surviving probe unique key, at any scope. A spilling probe may break
// this.
void appendProbeUniqueGroupings(
    NodeCP left,
    const PlanObjectSet& outputColumns,
    DriverOrderVector& driverOrder) {
  const PhysicalProperties& properties = left->physicalProperties();
  for (const auto* keys :
       {&properties.globalUnique, &properties.driverUnique}) {
    for (const PlanObjectSet& key : *keys) {
      if (key.isSubset(outputColumns)) {
        driverOrder.push_back(
            DriverOrder{
                .kind = DriverOrderKind::kGrouped,
                .columns = key.template toObjects<Column>()});
      }
    }
  }
}

// The probe (left) side's driver order survives when the join preserves
// probe rows. Build-emitting and cross joins drop them.
// TODO: order through a spillable join is not guaranteed once spilling is
// enabled; revisit when spilling is modeled.
DriverOrderVector joinDriverOrder(
    velox::core::JoinType joinType,
    NodeCP left,
    const ColumnVector& outputColumns) {
  if (Join::preservedSides(joinType).left) {
    DriverOrderVector driverOrder = retainedDriverOrder(left, outputColumns);
    appendProbeUniqueGroupings(
        left, PlanObjectSet::fromObjects(outputColumns), driverOrder);
    return driverOrder;
  }
  return {};
}

// Preserves placement at its existing scope while dropping merge order, which
// belongs only to the producing gather.
Partitioning inheritedPartition(const Partitioning& inputPartition) {
  return inputPartition.dropOrder();
}

// Driver placement of a node that keeps rows on their driver. The input's
// co-location on 'keys' survives any reordering, so it becomes placement on
// 'keys' unless the input's placement already proves it. That replaces an input
// partitioning on keys outside 'keys'.
Partitioning keptDriverPartition(
    const PhysicalProperties& props,
    const ExprVector& keys) {
  if (keys.empty() || !props.coLocates(PropertyScope::kDriver, keys) ||
      props.driverPartition.is(PartitionKind::kGather) ||
      props.driverPartition.coLocates(keys)) {
    return inheritedPartition(props.driverPartition);
  }
  return Partitioning::hash(PropertyScope::kDriver, keys);
}

// Preserves task and driver placement, driver order, and uniqueness for an
// operator that neither moves nor reshapes rows.
// Adds 'columns' as a unique key of 'properties' for a node that sees together
// the rows of 'input' with equal 'keys': across the relation when 'input'
// brings them to one task and one driver, and only within each driver
// otherwise.
void addUniqueKey(
    PhysicalProperties& properties,
    PlanObjectSet columns,
    const PhysicalProperties& input,
    const ExprVector& keys) {
  if (input.coLocates(PropertyScope::kGlobal, keys) &&
      input.coLocates(PropertyScope::kDriver, keys)) {
    properties.globalUnique.push_back(std::move(columns));
  } else {
    properties.driverUnique.push_back(std::move(columns));
  }
}

PhysicalProperties passThroughPhysical(NodeCP input) {
  const PhysicalProperties& props = input->physicalProperties();
  return PhysicalProperties{
      .globalPartition = inheritedPartition(props.globalPartition),
      .driverPartition = inheritedPartition(props.driverPartition),
      .driverOrder = props.driverOrder,
      .globalUnique = props.globalUnique,
      .driverUnique = props.driverUnique,
      .globalColocated = props.globalColocated};
}

// An exact Limit runs on one driver. It preserves the input's global
// partitioning, driver order, and uniqueness, while gathering its output
// at driver scope.
PhysicalProperties limitPhysical(NodeCP input) {
  PhysicalProperties properties = passThroughPhysical(input);
  properties.driverPartition = Partitioning::gather(PropertyScope::kDriver);
  return properties;
}

// A ranking or inference node keeps each row it emits on its task and driver,
// emits no row twice, and does not keep input order: placement, co-location on
// 'partitionKeys', and uniqueness survive.
PhysicalProperties rankedPhysical(
    NodeCP input,
    const ExprVector& partitionKeys) {
  const PhysicalProperties& props = input->physicalProperties();
  return PhysicalProperties{
      .globalPartition = inheritedPartition(props.globalPartition),
      .driverPartition = keptDriverPartition(props, partitionKeys),
      .globalUnique = props.globalUnique,
      .driverUnique = props.driverUnique,
      .globalColocated = props.globalColocated};
}

// A window keeps rows on their task and driver and emits each partition
// contiguously in an order unrelated to its input: placement, co-location on
// the partition keys, and uniqueness survive, and the output is grouped on the
// partition keys only.
PhysicalProperties windowPhysical(
    NodeCP input,
    const ExprVector& partitionKeys) {
  const PhysicalProperties& props = input->physicalProperties();
  ColumnVector partitionColumns;
  for (ExprCP key : partitionKeys) {
    partitionColumns.push_back(key->as<Column>());
  }
  return PhysicalProperties{
      .globalPartition = inheritedPartition(props.globalPartition),
      .driverPartition = keptDriverPartition(props, partitionKeys),
      .driverOrder = groupedDriverOrder(partitionColumns),
      .globalUnique = props.globalUnique,
      .driverUnique = props.driverUnique,
      .globalColocated = props.globalColocated};
}

// Sorting preserves placement and uniqueness while establishing local order.
PhysicalProperties sortedPhysical(
    NodeCP input,
    const ExprVector& orderKeys,
    const OrderTypeVector& orderTypes) {
  const PhysicalProperties& props = input->physicalProperties();
  return PhysicalProperties{
      .globalPartition = inheritedPartition(props.globalPartition),
      .driverPartition = inheritedPartition(props.driverPartition),
      .driverOrder = sortedDriverOrder(orderKeys, orderTypes),
      .globalUnique = props.globalUnique,
      .driverUnique = props.driverUnique,
      .globalColocated = props.globalColocated};
}

// Remaps the input partitioning through a Project's column map: each partition
// key (an input column) is re-expressed on the output column that projects it,
// whether identity or rename (`exprs[i]` is a bare reference to the key, so its
// output column `outputColumns[i]` carries the same values, hence the same hash
// partition). A key not projected as a bare column — dropped, or appearing only
// inside a computed expression — drops the partition to unspecified. Gather and
// unspecified pass through unchanged.
Partitioning projectPartition(
    const Partitioning& partitioning,
    const ExprVector& exprs,
    const ColumnVector& outputColumns) {
  if (partitioning.kind != PartitionKind::kPartitioned) {
    return partitioning.dropOrder();
  }
  ExprVector keys;
  keys.reserve(partitioning.keys.size());
  for (ExprCP key : partitioning.keys) {
    ExprCP projected = nullptr;
    for (size_t i = 0; i < exprs.size(); ++i) {
      if (exprs[i]->sameOrEqual(*key)) {
        projected = outputColumns[i];
        break;
      }
    }
    if (projected == nullptr) {
      return Partitioning::unspecified(partitioning.scope);
    }
    keys.push_back(projected);
  }
  Partitioning result = partitioning;
  result.keys = std::move(keys);
  return result;
}

// An output column equal to 'key', or null. Inner-join equalities merge the
// equated columns into one equivalence class (see Column::equals); every member
// holds the same value on every output row, so any surviving class member
// partitions the output exactly as 'key' does. Only columns form equivalence
// classes, so a non-column key has no substitute.
ExprCP survivingEquiKey(ExprCP key, const PlanObjectSet& outputColumns) {
  if (!key->is(PlanType::kColumnExpr)) {
    return nullptr;
  }

  if (const auto* equivalence = key->as<Column>()->equivalence()) {
    for (ColumnCP column : equivalence->columns) {
      if (outputColumns.contains(column)) {
        return column;
      }
    }
  }

  return nullptr;
}

// The input's partitioning re-expressed on the aggregate's output. An aggregate
// streams over its input without moving rows, so it preserves the input's
// partitioning — but only when that partitioning's keys are all grouping keys
// (the only input values the aggregate keeps): then those keys are a
// co-location of the groups and survive in the output, re-expressed on the
// grouping output columns they map to. A partitioning on anything else cannot
// be expressed on the output, so the partitioning is unknown. A
// grouping-set aggregate reads its GroupId, which has no known partitioning, so
// it falls into the unknown case. A non-hash distribution (gather / broadcast /
// arbitrary) is inherited by kind only, with its merge order dropped (see
// `Partitioning::dropOrder`), as the aggregate reorders rows and so does not
// preserve one. `groupingColumns` are the output columns holding the grouping
// values, aligned with `groupingKeys`.
Partitioning aggregateInputPartition(
    const Partitioning& inputPartition,
    const ExprVector& groupingKeys,
    const ColumnVector& groupingColumns) {
  if (inputPartition.kind != PartitionKind::kPartitioned) {
    return inputPartition.dropOrder();
  }
  ExprVector keys;
  keys.reserve(inputPartition.keys.size());
  for (ExprCP key : inputPartition.keys) {
    const auto it = std::ranges::find(groupingKeys, key);
    if (it == groupingKeys.end()) {
      return Partitioning::unspecified(inputPartition.scope);
    }
    keys.push_back(groupingColumns[it - groupingKeys.begin()]);
  }
  Partitioning result = inputPartition;
  result.keys = std::move(keys);
  return result;
}

// Output partitioning of an aggregation. A partial keeps its input's
// partitioning re-expressed on the output (see `aggregateInputPartition`), even
// with no grouping keys. A complete (single / final) global aggregate gathers
// to one task or driver; a grouped one re-expresses its input's partitioning
// like a partial. 'groupingColumns' are the leading output columns, aligned
// with 'groupingKeys'.
Partitioning aggregatePartition(
    AggregateStep step,
    const Partitioning& inputPartition,
    const ExprVector& groupingKeys,
    const ColumnVector& groupingColumns) {
  // Each worker aggregates its whole replica, so the output is replicated too.
  if (inputPartition.is(PartitionKind::kBroadcast)) {
    return inputPartition.dropOrder();
  }
  if (step != AggregateStep::kPartial && groupingKeys.empty()) {
    return Partitioning::gather(inputPartition.scope);
  }
  return aggregateInputPartition(inputPartition, groupingKeys, groupingColumns);
}

// The leading output columns of an aggregation, which hold the grouping values
// aligned one-to-one with its grouping keys.
ColumnVector aggregateGroupingColumns(
    const ColumnVector& outputColumns,
    size_t numGroupingKeys) {
  return ColumnVector{
      outputColumns.begin(),
      outputColumns.begin() + static_cast<ptrdiff_t>(numGroupingKeys)};
}

// The columns of a scan's 'outputColumns' that are the table columns 'names'
// whole, in order. Nullopt when one of them is not among 'outputColumns'.
template <typename Names>
std::optional<ColumnVector> findScanColumns(
    const ColumnVector& outputColumns,
    Names&& names) {
  ColumnVector columns;
  for (const auto& name : names) {
    auto it = std::ranges::find_if(outputColumns, [&](ColumnCP column) {
      return !column->isSubfield() && column->schemaName() == name;
    });
    if (it == outputColumns.end()) {
      return std::nullopt;
    }
    columns.push_back(*it);
  }
  return columns;
}

// Partitioning of 'partitionType' expressed over 'outputColumns': the
// connector's partition function on the columns matching 'layout's partition
// columns. Unspecified when a partition column is not among 'outputColumns',
// so the partitioning cannot be stated over them.
Partitioning bucketPartition(
    const connector::TableLayout* layout,
    const ColumnVector& outputColumns,
    const connector::PartitionType* partitionType) {
  const auto& partitionColumns = layout->partitionColumns();
  if (partitionType == nullptr || partitionColumns.empty()) {
    return {};
  }

  // A partitioning into one partition puts every row in the same partition, so
  // it tells a consumer nothing about where a row is: no partitioning at all.
  if (partitionType->numPartitions() == 1) {
    return {};
  }

  auto keys = findScanColumns(
      outputColumns,
      partitionColumns | std::views::transform(&connector::Column::name));
  if (!keys.has_value()) {
    return {};
  }
  return Partitioning{
      .kind = PartitionKind::kPartitioned,
      .partitionType = partitionType,
      .keys = ExprVector{keys->begin(), keys->end()},
      .scope = PropertyScope::kGlobal};
}

// Output partitioning of a scan: what the plan chose to read it by, not what
// its table affords. Unspecified for an ordinary read, so nothing downstream
// inherits a partitioning the plan does not rely on.
Partitioning scanGlobalPartition(
    BaseTableCP baseTable,
    const ColumnVector& outputColumns,
    const connector::PartitionType* groupedPartitionType) {
  return bucketPartition(
      baseTable->layout(), outputColumns, groupedPartitionType);
}

// The columns 'conjuncts' make constant, as `column = literal` does.
PlanObjectSet constantColumns(const ExprVector& conjuncts) {
  PlanObjectSet columns;
  for (ExprCP conjunct : conjuncts) {
    if (const auto equality = ExprFactory::literalEquality(conjunct);
        equality.has_value() && equality->first->isColumn()) {
      columns.add(equality->first);
    }
  }
  return columns;
}

// Unique keys of a scan: the table's primary key, without the columns the
// connector's filters ('scanHandle') make constant, when the scan outputs the
// rest of the key whole.
QGVector<PlanObjectSet> scanUnique(
    BaseTableCP baseTable,
    const ColumnVector& outputColumns,
    const TableAccessHandle* scanHandle) {
  const auto& primaryKey = baseTable->schemaTable->connectorTable->primaryKey();
  if (primaryKey.empty()) {
    return {};
  }
  folly::F14FastSet<std::string_view> constantNames;
  if (scanHandle != nullptr) {
    constantColumns(scanHandle->acceptedFilters)
        .forEach<Column>([&](ColumnCP column) {
          if (!column->isSubfield()) {
            constantNames.insert(column->schemaName());
          }
        });
  }
  auto key = findScanColumns(
      outputColumns,
      primaryKey | std::views::filter([&](const std::string& name) {
        return !constantNames.contains(name);
      }));
  if (!key.has_value()) {
    return {};
  }
  return {PlanObjectSet::fromObjects(*key)};
}

} // namespace

Partitioning Scan::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return physicalProperties().globalPartition;
}

Scan::Scan(Key key)
    : Node(
          NodeType::kScan,
          ColumnVector{key.outputColumns},
          leafProperties(
              key.placement,
              [&] {
                return PhysicalProperties{
                    .globalPartition = scanGlobalPartition(
                        key.baseTable,
                        key.outputColumns,
                        key.groupedPartitionType)};
              },
              {.unique = scanUnique(
                   key.baseTable,
                   key.outputColumns,
                   key.scanHandle)})),
      baseTable_(key.baseTable),
      scanHandle_(key.scanHandle),
      groupedPartitionType_(key.groupedPartitionType),
      placement_(key.placement) {
  VELOX_CHECK_NOT_NULL(baseTable_);
  VELOX_CHECK(
      placement_ == Placement::kUnplaced || onOneTask(placement_) ||
          !baseTable_->layout()->runsOnCoordinator(),
      "Scan of a coordinator-only table must run on one task");
  folly::F14FastSet<std::string_view> schemaNames;
  folly::F14FastSet<std::string> outputNames;
  schemaNames.reserve(this->outputColumns().size());
  outputNames.reserve(this->outputColumns().size());
  for (ColumnCP column : this->outputColumns()) {
    VELOX_CHECK(
        schemaNames.insert(column->name()).second,
        "Scan outputColumns contains duplicate underlying column name: {}",
        column->name());
    VELOX_CHECK(
        outputNames.insert(column->outputName()).second,
        "Scan outputColumns contains duplicate output name: {}",
        column->outputName());
  }
}

namespace {

// Hashes a single value. Pointer / integer / enum / range / Frame are handled
// generically; pointer-elements of ranges are hashed by address, matching how
// `Key::operator==` compares them.
template <typename T>
size_t hashOne(const T& value);

// Forward declaration: keeps `hashOf` (template) able to resolve to this
// non-template overload during phase-1 name lookup; otherwise the generic
// `hashOne<Frame>` template hits the catch-all static_assert.
size_t hashOne(const Frame& frame);
size_t hashOne(const Repeat::Selection& selection);
size_t hashOne(const Repeat::Distinct& distinct);

template <typename T>
constexpr bool isOptional = false;

template <typename T>
constexpr bool isOptional<std::optional<T>> = true;

// Hashes a list of fields by combining `hashOne` of each via `hashMix`.
template <typename... Args>
size_t hashOf(const Args&... args) {
  size_t hash = 0;
  ((hash = velox::bits::hashMix(hash, hashOne(args))), ...);
  return hash;
}

size_t hashOne(const Frame& frame) {
  return hashOf(
      frame.type,
      frame.startType,
      frame.startValue,
      frame.endType,
      frame.endValue);
}

size_t hashOne(const Repeat::Selection& selection) {
  return hashOf(selection.kind, selection.count);
}

size_t hashOne(const Repeat::Distinct& distinct) {
  return hashOf(
      distinct.kind,
      distinct.hopElements,
      distinct.excluded,
      distinct.closes,
      distinct.visited);
}

template <typename T>
size_t hashOne(const T& value) {
  if constexpr (std::is_pointer_v<T>) {
    return reinterpret_cast<uintptr_t>(value);
  } else if constexpr (std::is_enum_v<T>) {
    return static_cast<size_t>(value);
  } else if constexpr (std::is_integral_v<T>) {
    return static_cast<size_t>(value);
  } else if constexpr (isOptional<T>) {
    // An absent optional must not collide with any present value, so mix in
    // whether it is set.
    return value.has_value() ? velox::bits::hashMix(1, hashOne(*value)) : 0;
  } else if constexpr (requires {
                         value.begin();
                         value.end();
                       }) {
    size_t hash = 0;
    for (const auto& element : value) {
      hash = velox::bits::hashMix(hash, hashOne(element));
    }
    return hash;
  } else {
    static_assert(sizeof(T) == 0, "Add a hashOne overload for this type");
  }
}

} // namespace

size_t Scan::KeyHash::operator()(const Scan* node) const {
  return hashOf(
      node->baseTable(),
      node->outputColumns(),
      node->scanHandle(),
      node->groupedPartitionType(),
      node->placement());
}

Partitioning Scan::groupedPartition(
    const connector::PartitionType* partitionType) const {
  return scanGlobalPartition(baseTable_, outputColumns(), partitionType);
}

Partitioning Scan::storageBucketing() const {
  const connector::TableLayout* layout = baseTable_->layout();
  return bucketPartition(
      layout, outputColumns(), layout->partitionType().get());
}

size_t Scan::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.baseTable,
      key.outputColumns,
      key.scanHandle,
      key.groupedPartitionType,
      key.placement);
}

bool Scan::KeyEq::operator()(const Scan* left, const Scan* right) const {
  return left->baseTable() == right->baseTable() &&
      left->outputColumns() == right->outputColumns() &&
      left->scanHandle() == right->scanHandle() &&
      left->groupedPartitionType() == right->groupedPartitionType() &&
      left->placement() == right->placement();
}

bool Scan::KeyEq::operator()(const Key& key, const Scan* node) const {
  return key.baseTable == node->baseTable() &&
      key.outputColumns == node->outputColumns() &&
      key.scanHandle == node->scanHandle() &&
      key.groupedPartitionType == node->groupedPartitionType() &&
      key.placement == node->placement();
}

bool Scan::KeyEq::operator()(const Scan* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning Filter::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

namespace {

// Given the unique keys of a filter's input, 'keys', returns the unique keys of
// its output: each input key without the columns that 'predicates' make
// constant, as `column = literal` does. The filter keeps a subset of the rows,
// so every input key still holds. A constant column adds nothing to a key. For
// an input unique on (a, b, c):
//   - `c = 2` -> unique on (a, b)
//   - `a = 1 AND b = 1 AND c = 2` -> unique on (), i.e. at most one row
QGVector<PlanObjectSet> uniqueKeysAfterFilter(
    QGVector<PlanObjectSet> keys,
    const ExprVector& predicates) {
  const PlanObjectSet constants = constantColumns(predicates);
  for (PlanObjectSet& key : keys) {
    key.except(constants);
  }
  return keys;
}

} // namespace

ExprVector Filter::stackedPredicates(NodeCP node) {
  ExprVector predicates;
  for (; node->is(NodeType::kFilter); node = node->as<Filter>()->input()) {
    const auto& own = node->as<Filter>()->predicates();
    predicates.insert(predicates.end(), own.begin(), own.end());
  }
  return predicates;
}

Filter::Filter(Key key)
    : Node(
          NodeType::kFilter,
          ColumnVector{key.input->outputColumns()},
          derivedProperties(
              {key.input},
              [&] {
                PhysicalProperties properties = passThroughPhysical(key.input);
                properties.globalUnique = uniqueKeysAfterFilter(
                    std::move(properties.globalUnique), key.predicates);
                properties.driverUnique = uniqueKeysAfterFilter(
                    std::move(properties.driverUnique), key.predicates);
                // A driver key that contains a global key adds nothing.
                std::erase_if(
                    properties.driverUnique,
                    [&](const PlanObjectSet& driverKey) {
                      return std::ranges::any_of(
                          properties.globalUnique,
                          [&](const PlanObjectSet& globalKey) {
                            return globalKey.isSubset(driverKey);
                          });
                    });
                return properties;
              },
              [&] {
                return RelationalProperties{
                    .unique = uniqueKeysAfterFilter(
                        key.input->relationalProperties().unique,
                        key.predicates)};
              })),
      input_(key.input),
      predicates_(std::move(key.predicates)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!predicates_.empty(), "Filter must have at least one predicate");
}

size_t Filter::KeyHash::operator()(const Filter* filter) const {
  return hashOf(filter->input(), filter->predicates());
}

size_t Filter::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.predicates);
}

bool Filter::KeyEq::operator()(const Filter* left, const Filter* right) const {
  return left->input() == right->input() &&
      left->predicates() == right->predicates();
}

bool Filter::KeyEq::operator()(const Key& key, const Filter* filter) const {
  return key.input == filter->input() && key.predicates == filter->predicates();
}

bool Filter::KeyEq::operator()(const Filter* filter, const Key& key) const {
  return (*this)(key, filter);
}

Partitioning Project::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return projectPartition(inputPartitions[0], exprs_, outputColumns());
}

Project::Project(Key key)
    : Node(
          NodeType::kProject,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] {
                return PhysicalProperties{
                    .globalPartition = projectPartition(
                        key.input->physicalProperties().globalPartition,
                        key.exprs,
                        key.outputColumns),
                    .driverPartition = projectPartition(
                        key.input->physicalProperties().driverPartition,
                        key.exprs,
                        key.outputColumns),
                    .driverOrder =
                        retainedDriverOrder(key.input, key.outputColumns),
                    .globalUnique = remapKeySets(
                        key.input->physicalProperties().globalUnique,
                        key.exprs,
                        key.outputColumns),
                    .driverUnique = remapKeySets(
                        key.input->physicalProperties().driverUnique,
                        key.exprs,
                        key.outputColumns),
                    .globalColocated = remapKeySets(
                        key.input->physicalProperties().globalColocated,
                        key.exprs,
                        key.outputColumns)};
              },
              [&] {
                return projectRelational(
                    key.input, key.exprs, key.outputColumns);
              })),
      input_(key.input),
      exprs_(std::move(key.exprs)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_EQ(this->outputColumns().size(), exprs_.size());
}

bool Project::isConstantRow() const {
  return input()->is(NodeType::kValues) &&
      input()->as<Values>()->cardinality() == 1 &&
      std::ranges::all_of(exprs_, [](ExprCP expr) {
           return expr->is(PlanType::kLiteralExpr);
         });
}

bool Project::isDeterministic() const {
  for (ExprCP expr : exprs_) {
    if (expr->containsNonDeterministic()) {
      return false;
    }
  }
  return true;
}

size_t Project::KeyHash::operator()(const Project* node) const {
  return hashOf(node->input(), node->outputColumns(), node->exprs());
}

size_t Project::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.outputColumns, key.exprs);
}

bool Project::KeyEq::operator()(const Project* left, const Project* right)
    const {
  return left->input() == right->input() && left->exprs() == right->exprs() &&
      left->outputColumns() == right->outputColumns();
}

bool Project::KeyEq::operator()(const Key& key, const Project* node) const {
  return key.input == node->input() && key.exprs == node->exprs() &&
      key.outputColumns == node->outputColumns();
}

bool Project::KeyEq::operator()(const Project* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning Limit::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

// static
bool Limit::keepsAllRows(NodeCP input, int64_t offset, int64_t count) {
  return offset == 0 && count > 0 && input->atMostOneRow();
}

Limit::Limit(Key key)
    : Node(
          NodeType::kLimit,
          ColumnVector{key.input->outputColumns()},
          derivedProperties(
              {key.input},
              [&] {
                return key.partial ? passThroughPhysical(key.input)
                                   : limitPhysical(key.input);
              },
              [&] { return subsetRelational(key.input); })),
      input_(key.input),
      offset_(key.offset),
      count_(key.count),
      partial_(key.partial) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_GE(offset_, 0);
  VELOX_CHECK_GE(count_, 0);
}

size_t Limit::KeyHash::operator()(const Limit* node) const {
  return hashOf(
      node->input(), node->offset(), node->count(), node->isPartial());
}

size_t Limit::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.offset, key.count, key.partial);
}

bool Limit::KeyEq::operator()(const Limit* left, const Limit* right) const {
  return left->input() == right->input() && left->offset() == right->offset() &&
      left->count() == right->count() &&
      left->isPartial() == right->isPartial();
}

bool Limit::KeyEq::operator()(const Key& key, const Limit* node) const {
  return key.input == node->input() && key.offset == node->offset() &&
      key.count == node->count() && key.partial == node->isPartial();
}

bool Limit::KeyEq::operator()(const Limit* node, const Key& key) const {
  return (*this)(key, node);
}

namespace {

// Checks a position Velox reads as a channel of the input. 'role' names it in
// the error.
void checkColumns(const ExprVector& exprs, std::string_view role) {
  for (ExprCP expr : exprs) {
    VELOX_CHECK(
        expr->is(PlanType::kColumnExpr),
        "{} must be a column: {}",
        role,
        expr->toString());
  }
}

// Checks that each partition key appears once, and each order key once and
// never as a partition key. 'node' names the node in the error.
void checkDistinctKeys(
    const ExprVector& partitionKeys,
    const ExprVector& orderKeys,
    std::string_view node) {
  folly::F14FastSet<ExprCP> seen;
  for (ExprCP key : partitionKeys) {
    VELOX_CHECK(
        seen.insert(key).second,
        "{} partition key repeats: {}",
        node,
        key->toString());
  }
  for (ExprCP key : orderKeys) {
    VELOX_CHECK(
        seen.insert(key).second,
        "{} order key repeats a key: {}",
        node,
        key->toString());
  }
}

} // namespace

ColumnVector Node::outputsAmong(const ColumnVector& columns) const {
  const auto produced = PlanObjectSet::fromObjects(outputColumns_);
  ColumnVector result;
  for (ColumnCP column : columns) {
    if (produced.contains(column)) {
      result.push_back(column);
    }
  }
  return result;
}

bool Node::emitsInputColumns() const {
  switch (nodeType_) {
    case NodeType::kSort:
    case NodeType::kTopN:
    case NodeType::kWindow:
    case NodeType::kInference:
    case NodeType::kRowNumber:
    case NodeType::kTopNRowNumber:
    case NodeType::kEnforceDistinct:
    case NodeType::kMarkDistinct:
    case NodeType::kLimit:
    case NodeType::kExchange:
      return true;
    default:
      return false;
  }
}

Partitioning Sort::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

Sort::Sort(Key key)
    : Node(
          NodeType::kSort,
          ColumnVector{key.input->outputColumns()},
          derivedProperties(
              {key.input},
              [&] {
                return sortedPhysical(key.input, key.orderKeys, key.orderTypes);
              },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      orderKeys_(std::move(key.orderKeys)),
      orderTypes_(std::move(key.orderTypes)),
      partial_(key.partial) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!orderKeys_.empty(), "Sort must have at least one order key");
  VELOX_CHECK_EQ(orderKeys_.size(), orderTypes_.size());
  checkColumns(orderKeys_, "Sort order key");
}

size_t Sort::KeyHash::operator()(const Sort* node) const {
  return hashOf(
      node->input(), node->orderKeys(), node->orderTypes(), node->isPartial());
}

size_t Sort::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.orderKeys, key.orderTypes, key.partial);
}

bool Sort::KeyEq::operator()(const Sort* left, const Sort* right) const {
  return left->input() == right->input() &&
      left->orderKeys() == right->orderKeys() &&
      left->orderTypes() == right->orderTypes() &&
      left->isPartial() == right->isPartial();
}

bool Sort::KeyEq::operator()(const Key& key, const Sort* node) const {
  return key.input == node->input() && key.orderKeys == node->orderKeys() &&
      key.orderTypes == node->orderTypes() && key.partial == node->isPartial();
}

bool Sort::KeyEq::operator()(const Sort* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning TopN::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

TopN::TopN(Key key)
    : Node(
          NodeType::kTopN,
          ColumnVector{key.input->outputColumns()},
          derivedProperties(
              {key.input},
              [&] {
                return sortedPhysical(key.input, key.orderKeys, key.orderTypes);
              },
              [&] { return subsetRelational(key.input); })),
      input_(key.input),
      orderKeys_(std::move(key.orderKeys)),
      orderTypes_(std::move(key.orderTypes)),
      offset_(key.offset),
      count_(key.count),
      partial_(key.partial) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!orderKeys_.empty(), "TopN must have at least one order key");
  VELOX_CHECK_EQ(orderKeys_.size(), orderTypes_.size());
  checkColumns(orderKeys_, "TopN order key");
  VELOX_CHECK_GE(offset_, 0);
  VELOX_CHECK_GE(count_, 0);
}

size_t TopN::KeyHash::operator()(const TopN* node) const {
  return hashOf(
      node->input(),
      node->orderKeys(),
      node->orderTypes(),
      node->offset(),
      node->count(),
      node->isPartial());
}

size_t TopN::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      key.orderKeys,
      key.orderTypes,
      key.offset,
      key.count,
      key.partial);
}

bool TopN::KeyEq::operator()(const TopN* left, const TopN* right) const {
  return left->input() == right->input() &&
      left->orderKeys() == right->orderKeys() &&
      left->orderTypes() == right->orderTypes() &&
      left->offset() == right->offset() && left->count() == right->count() &&
      left->isPartial() == right->isPartial();
}

bool TopN::KeyEq::operator()(const Key& key, const TopN* node) const {
  return key.input == node->input() && key.orderKeys == node->orderKeys() &&
      key.orderTypes == node->orderTypes() && key.offset == node->offset() &&
      key.count == node->count() && key.partial == node->isPartial();
}

bool TopN::KeyEq::operator()(const TopN* node, const Key& key) const {
  return (*this)(key, node);
}

namespace {

// Physical properties of an aggregate's output, by step. A `kPartial`
// pre-aggregates per task without moving rows or gathering (even for an empty
// grouping): it keeps the input's partitioning re-expressed on its output, but
// its keys are not globally unique (the same key recurs across tasks).
// `kSingle` / `kFinal` emit each group once per driver, and partitioned on the
// grouping keys when the input is (the `kFinal`'s input is the exchange that
// partitioned the partials).
PhysicalProperties aggregatePhysical(const Aggregation::Key& key) {
  // The grouping values are materialized as the leading output columns, aligned
  // one-to-one with `groupingKeys`; properties are expressed over those output
  // columns, not the (possibly computed) grouping-key expressions.
  const ColumnVector groupingColumns =
      aggregateGroupingColumns(key.outputColumns, key.groupingKeys.size());
  const PhysicalProperties& input = key.input->physicalProperties();
  const Partitioning globalPartition = aggregatePartition(
      key.step, input.globalPartition, key.groupingKeys, groupingColumns);
  const Partitioning driverPartition = aggregatePartition(
      key.step, input.driverPartition, key.groupingKeys, groupingColumns);
  // Every step computes a group on the task that holds its rows.
  QGVector<PlanObjectSet> colocated =
      remapKeySets(colocatedSets(input), key.groupingKeys, groupingColumns);
  if (key.step == AggregateStep::kPartial) {
    // A group may be emitted more than once, so this is not a Grouped local
    // property.
    return PhysicalProperties{
        .globalPartition = globalPartition,
        .driverPartition = driverPartition,
        .globalColocated = std::move(colocated)};
  }
  PhysicalProperties properties{
      .globalPartition = globalPartition,
      .driverPartition = driverPartition,
      .driverOrder = groupedDriverOrder(groupingColumns),
      .globalColocated = std::move(colocated)};
  // Without grouping keys the key is the empty set: one row per driver, and
  // one in all when the input is gathered. A grouping-set aggregate's group-id
  // is one of the keys, so distinct key sets stay distinct.
  addUniqueKey(
      properties,
      PlanObjectSet::fromObjects(groupingColumns),
      input,
      key.groupingKeys);
  return properties;
}

// A single-step aggregation emits each group once, so it is unique on its
// grouping columns. Without grouping keys it emits exactly one row.
RelationalProperties aggregateRelational(const Aggregation::Key& key) {
  VELOX_CHECK(
      key.step == AggregateStep::kSingle,
      "A partial or final aggregation requires placed inputs");
  if (key.groupingKeys.empty()) {
    return singleRowRelational();
  }
  return {
      .unique = {PlanObjectSet::fromObjects(aggregateGroupingColumns(
          key.outputColumns, key.groupingKeys.size()))},
  };
}

} // namespace

Partitioning Aggregation::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return aggregatePartition(
      step_,
      inputPartitions[0],
      groupingKeys_,
      aggregateGroupingColumns(outputColumns(), groupingKeys_.size()));
}

bool Aggregation::producesRowOnEmptyInput() const {
  return groupingKeys_.empty() || !globalGroupingSets_.empty();
}

bool Aggregation::canFilterBelow(ExprCP conjunct) const {
  if (producesRowOnEmptyInput() || conjunct->containsNonDeterministic()) {
    return false;
  }
  const auto& outputs = outputColumns();
  return std::none_of(
      outputs.begin() + groupingKeys_.size(),
      outputs.end(),
      [&](ColumnCP output) { return conjunct->columns().contains(output); });
}

Aggregation::Key Aggregation::key() const {
  return {
      .input = input_,
      .groupingKeys = groupingKeys_,
      .aggregates = aggregates_,
      .outputColumns = outputColumns(),
      .step = step_,
      .groupId = groupId_,
      .globalGroupingSets = globalGroupingSets_,
  };
}

Aggregation::Aggregation(Key key)
    : Node(
          NodeType::kAggregate,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return aggregatePhysical(key); },
              [&] { return aggregateRelational(key); })),
      input_(key.input),
      groupingKeys_(std::move(key.groupingKeys)),
      aggregates_(std::move(key.aggregates)),
      step_(key.step),
      groupId_(key.groupId),
      globalGroupingSets_(std::move(key.globalGroupingSets)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_EQ(
      this->outputColumns().size(), groupingKeys_.size() + aggregates_.size());
  // Velox couples the two: a group-id key is meaningful for empty-input default
  // rows only alongside the global sets it labels.
  VELOX_CHECK_EQ(groupId_ != nullptr, !globalGroupingSets_.empty());
  if (groupId_ != nullptr) {
    VELOX_CHECK(
        std::ranges::find(groupingKeys_, groupId_) != groupingKeys_.end(),
        "groupId must be one of the grouping keys");
  }
}

size_t Aggregation::KeyHash::operator()(const Aggregation* node) const {
  size_t hash = hashOf(
      node->input(),
      node->groupingKeys(),
      node->aggregates(),
      node->outputColumns());
  hash = velox::bits::hashMix(hash, hashOf(node->groupId()));
  for (auto idx : node->globalGroupingSets()) {
    hash = velox::bits::hashMix(hash, static_cast<size_t>(idx));
  }
  return velox::bits::hashMix(hash, static_cast<size_t>(node->step()));
}

size_t Aggregation::KeyHash::operator()(const Key& key) const {
  size_t hash =
      hashOf(key.input, key.groupingKeys, key.aggregates, key.outputColumns);
  hash = velox::bits::hashMix(hash, hashOf(key.groupId));
  for (auto idx : key.globalGroupingSets) {
    hash = velox::bits::hashMix(hash, static_cast<size_t>(idx));
  }
  return velox::bits::hashMix(hash, static_cast<size_t>(key.step));
}

bool Aggregation::KeyEq::operator()(
    const Aggregation* left,
    const Aggregation* right) const {
  return left->input() == right->input() &&
      left->groupingKeys() == right->groupingKeys() &&
      left->aggregates() == right->aggregates() &&
      left->outputColumns() == right->outputColumns() &&
      left->step() == right->step() && left->groupId() == right->groupId() &&
      left->globalGroupingSets() == right->globalGroupingSets();
}

bool Aggregation::KeyEq::operator()(const Key& key, const Aggregation* node)
    const {
  return key.input == node->input() &&
      key.groupingKeys == node->groupingKeys() &&
      key.aggregates == node->aggregates() &&
      key.outputColumns == node->outputColumns() && key.step == node->step() &&
      key.groupId == node->groupId() &&
      key.globalGroupingSets == node->globalGroupingSets();
}

bool Aggregation::KeyEq::operator()(const Aggregation* node, const Key& key)
    const {
  return (*this)(key, node);
}

Partitioning GroupId::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return retainedPartition(inputPartitions[0], outputColumns());
}

GroupId::GroupId(Key key)
    : Node(
          NodeType::kGroupId,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] {
                return PhysicalProperties{
                    .globalPartition = retainedPartition(
                        key.input->physicalProperties().globalPartition,
                        key.outputColumns),
                    .driverPartition = retainedPartition(
                        key.input->physicalProperties().driverPartition,
                        key.outputColumns)};
              },
              [] { return RelationalProperties{}; })),
      input_(key.input),
      groupingKeys_(std::move(key.groupingKeys)),
      aggregationInputs_(std::move(key.aggregationInputs)),
      groupingSets_(std::move(key.groupingSets)),
      groupingKeyColumns_(std::move(key.groupingKeyColumns)),
      groupId_(key.groupId) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NOT_NULL(groupId_);
  VELOX_CHECK_EQ(groupId_->value().type->kind(), velox::TypeKind::BIGINT);
  VELOX_CHECK_EQ(groupingKeys_.size(), groupingKeyColumns_.size());
  VELOX_CHECK(!groupingSets_.empty());
  checkColumns(aggregationInputs_, "GroupId aggregation input");
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      groupingKeyColumns_.size() + aggregationInputs_.size() + 1);
}

size_t GroupId::KeyHash::operator()(const GroupId* node) const {
  size_t hash = hashOf(
      node->input(),
      node->groupingKeys(),
      node->aggregationInputs(),
      node->groupingKeyColumns(),
      node->groupId(),
      node->outputColumns());
  const auto& groupingSets = node->groupingSets();
  for (size_t setIdx = 0; setIdx < groupingSets.size(); ++setIdx) {
    // Mix setIdx and set size to break symmetry across index permutations
    // (e.g., {{1,2},{3}} vs {{1},{2,3}}).
    hash = velox::bits::hashMix(hash, setIdx);
    hash = velox::bits::hashMix(hash, groupingSets[setIdx].size());
    for (auto index : groupingSets[setIdx]) {
      hash = velox::bits::hashMix(hash, static_cast<size_t>(index));
    }
  }
  return hash;
}

size_t GroupId::KeyHash::operator()(const Key& key) const {
  size_t hash = hashOf(
      key.input,
      key.groupingKeys,
      key.aggregationInputs,
      key.groupingKeyColumns,
      key.groupId,
      key.outputColumns);
  const auto& groupingSets = key.groupingSets;
  for (size_t setIdx = 0; setIdx < groupingSets.size(); ++setIdx) {
    // Mix setIdx and set size to break symmetry across index permutations
    // (e.g., {{1,2},{3}} vs {{1},{2,3}}).
    hash = velox::bits::hashMix(hash, setIdx);
    hash = velox::bits::hashMix(hash, groupingSets[setIdx].size());
    for (auto index : groupingSets[setIdx]) {
      hash = velox::bits::hashMix(hash, static_cast<size_t>(index));
    }
  }
  return hash;
}

bool GroupId::KeyEq::operator()(const GroupId* left, const GroupId* right)
    const {
  return left->input() == right->input() &&
      left->groupingKeys() == right->groupingKeys() &&
      left->aggregationInputs() == right->aggregationInputs() &&
      left->groupingSets() == right->groupingSets() &&
      left->groupingKeyColumns() == right->groupingKeyColumns() &&
      left->groupId() == right->groupId() &&
      left->outputColumns() == right->outputColumns();
}

bool GroupId::KeyEq::operator()(const Key& key, const GroupId* node) const {
  return key.input == node->input() &&
      key.groupingKeys == node->groupingKeys() &&
      key.aggregationInputs == node->aggregationInputs() &&
      key.groupingSets == node->groupingSets() &&
      key.groupingKeyColumns == node->groupingKeyColumns() &&
      key.groupId == node->groupId() &&
      key.outputColumns == node->outputColumns();
}

bool GroupId::KeyEq::operator()(const GroupId* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning MarkDistinct::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

MarkDistinct::MarkDistinct(Key key)
    : Node(
          NodeType::kMarkDistinct,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return passThroughPhysical(key.input); },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      markers_(std::move(key.markers)),
      distinctKeys_(std::move(key.distinctKeys)),
      masks_(std::move(key.masks)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!markers_.empty());
  const size_t expectedMarkers = masks_.empty() ? 1 : masks_.size() + 1;
  VELOX_CHECK_EQ(markers_.size(), expectedMarkers);
  for (ColumnCP marker : markers_) {
    VELOX_CHECK_EQ(marker->value().type->kind(), velox::TypeKind::BOOLEAN);
  }
  for (ColumnCP mask : masks_) {
    VELOX_CHECK_EQ(mask->value().type->kind(), velox::TypeKind::BOOLEAN);
  }
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      input_->outputColumns().size() + markers_.size());
  VELOX_CHECK(
      !distinctKeys_.empty(),
      "MarkDistinct must have at least one distinct key");
  checkColumns(distinctKeys_, "MarkDistinct distinct key");
}

size_t MarkDistinct::KeyHash::operator()(const MarkDistinct* node) const {
  return hashOf(
      node->input(),
      node->markers(),
      node->distinctKeys(),
      node->masks(),
      node->outputColumns());
}

size_t MarkDistinct::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input, key.markers, key.distinctKeys, key.masks, key.outputColumns);
}

bool MarkDistinct::KeyEq::operator()(
    const MarkDistinct* left,
    const MarkDistinct* right) const {
  return left->input() == right->input() &&
      left->markers() == right->markers() &&
      left->distinctKeys() == right->distinctKeys() &&
      left->masks() == right->masks() &&
      left->outputColumns() == right->outputColumns();
}

bool MarkDistinct::KeyEq::operator()(const Key& key, const MarkDistinct* node)
    const {
  return key.input == node->input() && key.markers == node->markers() &&
      key.distinctKeys == node->distinctKeys() && key.masks == node->masks() &&
      key.outputColumns == node->outputColumns();
}

bool MarkDistinct::KeyEq::operator()(const MarkDistinct* node, const Key& key)
    const {
  return (*this)(key, node);
}

Partitioning Values::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return physicalProperties().globalPartition;
}

namespace {

// Number of rows of a Values with the folded 'rows' or the passthrough
// 'source'.
size_t valuesCardinality(
    const logical_plan::ValuesNode* source,
    const velox::Variant* rows) {
  if (rows != nullptr) {
    return rows->array().size();
  }
  return source != nullptr ? source->cardinality() : 0;
}

// The relational properties of a Values: at most one row is unique on the
// empty set.
RelationalProperties valuesRelational(const Values::Key& key) {
  const auto cardinality = valuesCardinality(key.source, key.rows);
  if (cardinality > 1) {
    return {};
  }
  return {.unique = {PlanObjectSet{}}, .singleRow = cardinality == 1};
}

} // namespace

Values::Values(Key key)
    : Node(
          NodeType::kValues,
          ColumnVector{key.outputColumns},
          leafProperties(
              key.placement,
              [] { return PhysicalProperties{}; },
              valuesRelational(key))),
      source_(key.source),
      rows_(key.rows),
      channels_(std::move(key.channels)),
      placement_(key.placement) {
  VELOX_CHECK(
      placement_ == Placement::kUnplaced || onOneTask(placement_),
      "Values must run on one task");
  VELOX_CHECK(
      source_ == nullptr || rows_ == nullptr,
      "Values cannot carry both a passthrough source and folded rows");

  const auto numColumns = this->outputColumns().size();
  VELOX_CHECK_EQ(
      channels_.size(),
      numColumns,
      "Values channels must have one entry per output column");

  if (source_ != nullptr) {
    const auto& rowType = source_->outputType();
    for (size_t i = 0; i < numColumns; ++i) {
      VELOX_CHECK_LT(channels_[i], rowType->size());
      VELOX_CHECK(
          rowType->childAt(channels_[i])
              ->equivalent(*this->outputColumns()[i]->value().type),
          "Values source column {} type must match outputColumns",
          i);
    }
  } else if (rows_ != nullptr) {
    VELOX_CHECK_EQ(
        rows_->kind(),
        velox::TypeKind::ARRAY,
        "Values folded rows must be an array of row variants");
    for (const auto& row : rows_->array()) {
      VELOX_CHECK_EQ(
          row.kind(),
          velox::TypeKind::ROW,
          "Values folded rows must be row variants");
      for (auto channel : channels_) {
        VELOX_CHECK_LT(channel, row.row().size());
      }
    }
  }
}

const velox::Variant& Values::valueAt(size_t row, size_t column) const {
  VELOX_CHECK_NOT_NULL(rows_);
  return rows_->array()[row].row()[channels_[column]];
}

size_t Values::cardinality() const {
  return valuesCardinality(source_, rows_);
}

bool Values::isEmpty(NodeCP node) {
  return node->is(NodeType::kValues) && node->as<Values>()->cardinality() == 0;
}

bool Values::isSingleRowNoColumns(NodeCP node) {
  return node->is(NodeType::kValues) && node->outputColumns().empty() &&
      node->as<Values>()->cardinality() == 1;
}

size_t Values::KeyHash::operator()(const Values* node) const {
  return hashOf(
      node->source(),
      node->rows(),
      node->outputColumns(),
      node->channels(),
      node->placement());
}

size_t Values::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.source, key.rows, key.outputColumns, key.channels, key.placement);
}

bool Values::KeyEq::operator()(const Values* left, const Values* right) const {
  return left->source() == right->source() && left->rows() == right->rows() &&
      left->outputColumns() == right->outputColumns() &&
      left->channels() == right->channels() &&
      left->placement() == right->placement();
}

bool Values::KeyEq::operator()(const Key& key, const Values* node) const {
  return key.source == node->source() && key.rows == node->rows() &&
      key.outputColumns == node->outputColumns() &&
      key.channels == node->channels() && key.placement == node->placement();
}

bool Values::KeyEq::operator()(const Values* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning Unnest::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return retainedPartition(inputPartitions[0], replicatedColumns());
}

PlanObjectSet Unnest::generatedColumns() const {
  PlanObjectSet columns;
  for (const auto& perExpression : unnestColumns_) {
    columns.unionObjects(perExpression);
  }
  if (ordinalityColumn_ != nullptr) {
    columns.add(ordinalityColumn_);
  }
  if (markerColumn_ != nullptr) {
    columns.add(markerColumn_);
  }
  return columns;
}

Unnest::Unnest(Key key)
    : Node(
          NodeType::kUnnest,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] {
                return PhysicalProperties{
                    .globalPartition = retainedPartition(
                        key.input->physicalProperties().globalPartition,
                        key.replicatedColumns),
                    .driverPartition = retainedPartition(
                        key.input->physicalProperties().driverPartition,
                        key.replicatedColumns),
                    .driverOrder =
                        retainedDriverOrder(key.input, key.replicatedColumns),
                    .globalColocated = remapKeySets(
                        colocatedSets(key.input->physicalProperties()),
                        ExprVector{
                            key.replicatedColumns.begin(),
                            key.replicatedColumns.end()},
                        key.replicatedColumns)};
              },
              [] { return RelationalProperties{}; })),
      input_(key.input),
      unnestExpressions_(std::move(key.unnestExpressions)),
      replicatedColumns_(std::move(key.replicatedColumns)),
      unnestColumns_(std::move(key.unnestColumns)),
      ordinalityColumn_(key.ordinalityColumn),
      markerColumn_(key.markerColumn) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(
      !unnestExpressions_.empty(), "Unnest must have at least one expression");
  VELOX_CHECK_EQ(
      unnestColumns_.size(),
      unnestExpressions_.size(),
      "Unnest unnestColumns must align with unnestExpressions");
  // Each expression unnests into one result column for an ARRAY, two (key,
  // value) for a MAP.
  for (size_t i = 0; i < unnestExpressions_.size(); ++i) {
    const auto kind = unnestExpressions_[i]->value().type->kind();
    if (kind == velox::TypeKind::ARRAY) {
      VELOX_CHECK_EQ(
          unnestColumns_[i].size(),
          1,
          "Unnest of an ARRAY expression produces one result column");
    } else if (kind == velox::TypeKind::MAP) {
      VELOX_CHECK_EQ(
          unnestColumns_[i].size(),
          2,
          "Unnest of a MAP expression produces two result columns (key, value)");
    } else {
      VELOX_FAIL(
          "Unnest expression must be ARRAY or MAP, got {}",
          unnestExpressions_[i]->value().type->toString());
    }
  }
  // Every outputColumns entry must be a Column the structured fields produce: a
  // replicated input column, a per-expression result, or the ordinality column.
  // Only per-expression results may be pruned from the output; replicated
  // columns and the ordinality column must all appear.
  PlanObjectSet produced;
  for (ColumnCP column : replicatedColumns_) {
    produced.add(column);
  }
  for (const auto& perExpr : unnestColumns_) {
    for (ColumnCP column : perExpr) {
      produced.add(column);
    }
  }
  if (ordinalityColumn_ != nullptr) {
    produced.add(ordinalityColumn_);
  }
  if (markerColumn_ != nullptr) {
    VELOX_CHECK_EQ(
        markerColumn_->value().type->kind(),
        velox::TypeKind::BOOLEAN,
        "Unnest markerColumn must be BOOLEAN");
    produced.add(markerColumn_);
  }

  for (ColumnCP column : this->outputColumns()) {
    VELOX_CHECK(
        produced.contains(column),
        "Unnest outputColumns references a Column not produced by structured fields");
  }

  const auto outputSet = PlanObjectSet::fromObjects(this->outputColumns());
  for (ColumnCP column : replicatedColumns_) {
    VELOX_CHECK(
        outputSet.contains(column),
        "Unnest replicatedColumns must all appear in outputColumns");
  }
  VELOX_CHECK(
      ordinalityColumn_ == nullptr || outputSet.contains(ordinalityColumn_),
      "Unnest ordinalityColumn must appear in outputColumns");
  VELOX_CHECK(
      markerColumn_ == nullptr || outputSet.contains(markerColumn_),
      "Unnest markerColumn must appear in outputColumns");
}

size_t Unnest::KeyHash::operator()(const Unnest* node) const {
  size_t hash = hashOf(
      node->input(),
      node->unnestExpressions(),
      node->outputColumns(),
      node->replicatedColumns(),
      node->ordinalityColumn(),
      node->markerColumn());
  const auto& unnestColumns = node->unnestColumns();
  for (size_t idx = 0; idx < unnestColumns.size(); ++idx) {
    // Mix idx and inner size to break symmetry across index permutations
    // (e.g., [[a,b],[c]] vs [[a],[b,c]]).
    hash = velox::bits::hashMix(hash, idx);
    hash = velox::bits::hashMix(hash, unnestColumns[idx].size());
    for (const auto* column : unnestColumns[idx]) {
      hash = velox::bits::hashMix(hash, reinterpret_cast<uintptr_t>(column));
    }
  }
  return hash;
}

size_t Unnest::KeyHash::operator()(const Key& key) const {
  size_t hash = hashOf(
      key.input,
      key.unnestExpressions,
      key.outputColumns,
      key.replicatedColumns,
      key.ordinalityColumn,
      key.markerColumn);
  const auto& unnestColumns = key.unnestColumns;
  for (size_t idx = 0; idx < unnestColumns.size(); ++idx) {
    // Mix idx and inner size to break symmetry across index permutations
    // (e.g., [[a,b],[c]] vs [[a],[b,c]]).
    hash = velox::bits::hashMix(hash, idx);
    hash = velox::bits::hashMix(hash, unnestColumns[idx].size());
    for (const auto* column : unnestColumns[idx]) {
      hash = velox::bits::hashMix(hash, reinterpret_cast<uintptr_t>(column));
    }
  }
  return hash;
}

bool Unnest::KeyEq::operator()(const Unnest* left, const Unnest* right) const {
  return left->input() == right->input() &&
      left->unnestExpressions() == right->unnestExpressions() &&
      left->replicatedColumns() == right->replicatedColumns() &&
      left->unnestColumns() == right->unnestColumns() &&
      left->ordinalityColumn() == right->ordinalityColumn() &&
      left->markerColumn() == right->markerColumn() &&
      left->outputColumns() == right->outputColumns();
}

bool Unnest::KeyEq::operator()(const Key& key, const Unnest* node) const {
  return key.input == node->input() &&
      key.unnestExpressions == node->unnestExpressions() &&
      key.replicatedColumns == node->replicatedColumns() &&
      key.unnestColumns == node->unnestColumns() &&
      key.ordinalityColumn == node->ordinalityColumn() &&
      key.markerColumn == node->markerColumn() &&
      key.outputColumns == node->outputColumns();
}

bool Unnest::KeyEq::operator()(const Unnest* node, const Key& key) const {
  return (*this)(key, node);
}

namespace {

// Output global partitioning of a union:
//  - Gather, when every leg is already gathered (single-task): the union then
//    runs as one task, so no isolating exchange is needed.
//  - Otherwise bucketed on the union output columns, when every leg is
//    connector-bucketed on leg columns that map (via legColumns) to those same
//    output columns, with copartitionable partitionings. The representative
//    type is the min-partition-count leg's — its count equals the copartition's
//    — reused as a query-lifetime pointer.
//  - Unspecified otherwise, so the union then distributes its legs
//    independently.
Partitioning unionGlobalPartition(
    std::span<const Partitioning> legPartitions,
    const QGVector<ColumnVector>& allLegColumns,
    const ColumnVector& outputColumns) {
  bool allGathered = true;
  for (const Partitioning& legPartition : legPartitions) {
    if (!legPartition.is(PartitionKind::kGather)) {
      allGathered = false;
      break;
    }
  }
  if (allGathered) {
    return Partitioning::gather(PropertyScope::kGlobal);
  }
  // Every leg is on every worker, so the union is on every worker too.
  if (std::ranges::all_of(legPartitions, [](const Partitioning& leg) {
        return leg.is(PartitionKind::kBroadcast);
      })) {
    return Partitioning::globalBroadcast();
  }

  // A partitionType of nullptr is standard hash partitioning; a non-null one is
  // a connector's bucketing. Two legs co-partition on the mapped output keys
  // when both are standard hash (same hash, so a given key value lands on the
  // same partition in every leg) or both are copartitionable connector types.
  // The two kinds never co-partition with each other.
  const connector::PartitionType* representative = nullptr;
  ExprVector outputKeys;
  for (size_t leg = 0; leg < legPartitions.size(); ++leg) {
    const Partitioning& part = legPartitions[leg];
    if (part.kind != PartitionKind::kPartitioned) {
      return {};
    }
    // Map each leg partition key to the union output column at the same index.
    const ColumnVector& legColumns = allLegColumns[leg];
    ExprVector legOutputKeys;
    legOutputKeys.reserve(part.keys.size());
    for (ExprCP legKey : part.keys) {
      ExprCP mapped = nullptr;
      for (size_t i = 0; i < legColumns.size(); ++i) {
        if (legColumns[i] == legKey) {
          mapped = outputColumns[i];
          break;
        }
      }
      if (mapped == nullptr) {
        return {};
      }
      legOutputKeys.push_back(mapped);
    }

    if (leg == 0) {
      outputKeys = std::move(legOutputKeys);
      representative = part.partitionType;
      continue;
    }
    if (legOutputKeys.size() != outputKeys.size()) {
      return {};
    }
    for (size_t i = 0; i < outputKeys.size(); ++i) {
      if (legOutputKeys[i] != outputKeys[i]) {
        return {};
      }
    }
    const auto common = Partitioning::commonUnionPartitionType(
        representative, part.partitionType);
    if (!common.has_value()) {
      return {};
    }
    representative = common->connectorType;
  }
  return Partitioning{
      .kind = PartitionKind::kPartitioned,
      .partitionType = representative,
      .keys = std::move(outputKeys),
      .scope = PropertyScope::kGlobal};
}

// Each input is non-null and presents its leg's columns, which line up with
// the outputs by position.
void checkColumns(const UnionAll::Key& key) {
  VELOX_CHECK_GE(key.inputs.size(), 2, "UnionAll requires at least two inputs");
  for (auto* input : key.inputs) {
    VELOX_CHECK_NOT_NULL(input);
  }
  VELOX_CHECK_EQ(
      key.legColumns.size(),
      key.inputs.size(),
      "UnionAll legColumns must have one entry per input");
  for (size_t i = 0; i < key.inputs.size(); ++i) {
    VELOX_CHECK_EQ(
        key.legColumns[i].size(),
        key.outputColumns.size(),
        "UnionAll legColumns[i] must align with outputColumns");
    const auto available =
        PlanObjectSet::fromObjects(key.inputs[i]->outputColumns());
    for (ColumnCP column : key.legColumns[i]) {
      VELOX_CHECK(
          available.contains(column),
          "UnionAll legColumns[{}] references a Column not in inputs[{}]->outputColumns()",
          i,
          i);
    }
  }
}

// Checks the columns before deriving the partitioning, which maps them by
// position.
Node::Properties unionProperties(const UnionAll::Key& key) {
  checkColumns(key);
  if (!placedInputs(key.inputs)) {
    return RelationalProperties{};
  }
  return PhysicalProperties{
      .globalPartition = unionGlobalPartition(
          Node::globalPartitions(key.inputs),
          key.legColumns,
          key.outputColumns),
      // UnionAll deals input batches round-robin across drivers, so no driver
      // placement is guaranteed.
      .driverPartition = Partitioning::arbitrary(PropertyScope::kDriver)};
}

} // namespace

Partitioning UnionAll::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return unionGlobalPartition(inputPartitions, legColumns_, outputColumns());
}

UnionAll::UnionAll(Key key)
    : Node(
          NodeType::kUnionAll,
          ColumnVector{key.outputColumns},
          unionProperties(key)),
      inputs_(std::move(key.inputs)),
      legColumns_(std::move(key.legColumns)) {}

size_t UnionAll::KeyHash::operator()(const UnionAll* node) const {
  const auto& legColumns = node->legColumns();
  size_t hash = hashOf(node->inputs(), node->outputColumns());
  for (size_t i = 0; i < legColumns.size(); ++i) {
    // Mix the leg index and size to break symmetry across pointer permutations
    // (e.g., [[a,b],[c,d]] vs [[a,d],[c,b]]).
    hash = velox::bits::hashMix(hash, i);
    hash = velox::bits::hashMix(hash, legColumns[i].size());
    for (const auto* column : legColumns[i]) {
      hash = velox::bits::hashMix(hash, reinterpret_cast<uintptr_t>(column));
    }
  }
  return hash;
}

size_t UnionAll::KeyHash::operator()(const Key& key) const {
  size_t hash = hashOf(key.inputs, key.outputColumns);
  for (size_t i = 0; i < key.legColumns.size(); ++i) {
    // Mix the leg index and size to break symmetry across pointer permutations
    // (e.g., [[a,b],[c,d]] vs [[a,d],[c,b]]).
    hash = velox::bits::hashMix(hash, i);
    hash = velox::bits::hashMix(hash, key.legColumns[i].size());
    for (const auto* column : key.legColumns[i]) {
      hash = velox::bits::hashMix(hash, reinterpret_cast<uintptr_t>(column));
    }
  }
  return hash;
}

bool UnionAll::KeyEq::operator()(const UnionAll* left, const UnionAll* right)
    const {
  return std::ranges::equal(left->inputs(), right->inputs()) &&
      left->legColumns() == right->legColumns() &&
      left->outputColumns() == right->outputColumns();
}

bool UnionAll::KeyEq::operator()(const Key& key, const UnionAll* node) const {
  return std::ranges::equal(key.inputs, node->inputs()) &&
      key.legColumns == node->legColumns() &&
      key.outputColumns == node->outputColumns();
}

bool UnionAll::KeyEq::operator()(const UnionAll* node, const Key& key) const {
  return (*this)(key, node);
}

bool Join::projectsMark(velox::core::JoinType joinType) {
  return joinType == velox::core::JoinType::kLeftSemiProject ||
      joinType == velox::core::JoinType::kRightSemiProject;
}

bool Join::preservesSource(
    velox::core::JoinType joinType,
    ColumnCP source,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns) {
  const auto preserved = preservedSides(joinType);
  return (preserved.left && leftColumns.contains(source)) ||
      (preserved.right && rightColumns.contains(source));
}

Partitioning Join::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& builder) const {
  return outputPartitioning(
      joinType_,
      inputPartitions[0],
      inputPartitions[1],
      leftKeys_,
      rightKeys_,
      PlanObjectSet::fromObjects(outputColumns()),
      outputColumns(),
      sourceColumns_,
      builder);
}

namespace {

Partitioning joinDriverPartitioning(const Join::Key& key, Builder& builder) {
  // Probe placement survives only when the join preserves probe rows. Two
  // gathered inputs remain gathered for every join type.
  const Partitioning& left = key.left->physicalProperties().driverPartition;
  const Partitioning& right = key.right->physicalProperties().driverPartition;
  const bool preservesProbe = Join::preservedSides(key.joinType).left;
  if (!preservesProbe &&
      !(left.is(PartitionKind::kGather) && right.is(PartitionKind::kGather))) {
    return Partitioning::unspecified(PropertyScope::kDriver);
  }
  const auto outputColumns = PlanObjectSet::fromObjects(key.outputColumns);
  Partitioning result = Join::outputPartitioning(
      key.joinType,
      left,
      right,
      key.leftKeys,
      key.rightKeys,
      outputColumns,
      key.outputColumns,
      key.effectiveSourceColumns(),
      builder);
  if (!preservesProbe || result.is(PartitionKind::kPartitioned) ||
      result.is(PartitionKind::kGather)) {
    return result;
  }
  // A globally unique probe key names one probe row, and that row's output
  // stays on its driver.
  for (const PlanObjectSet& unique :
       key.left->physicalProperties().globalUnique) {
    if (unique.isSubset(outputColumns)) {
      return Partitioning::hash(
          PropertyScope::kDriver, unique.toObjects<Expr>());
    }
  }
  return result;
}

// The key sets of the join's 'sides', re-expressed on the output columns.
// 'sideSets' returns a side's key sets.
template <typename SideSets>
QGVector<PlanObjectSet> joinSideSets(
    const Join::Key& key,
    Join::Sides sides,
    const SideSets& sideSets) {
  ExprVector sources;
  for (ColumnCP source : key.effectiveSourceColumns()) {
    sources.push_back(source);
  }
  QGVector<PlanObjectSet> result;
  const auto keepSetsOf = [&](NodeCP side) {
    for (PlanObjectSet& set :
         remapKeySets(sideSets(side), sources, key.outputColumns)) {
      result.push_back(std::move(set));
    }
  };
  if (sides.left) {
    keepSetsOf(key.left);
  }
  if (sides.right) {
    keepSetsOf(key.right);
  }
  return result;
}

// The unique keys of each side the join emits each row of at most once hold
// for the output. 'sideKeys' returns a side's unique keys.
template <typename SideKeys>
QGVector<PlanObjectSet> joinUniqueKeys(
    const Join::Key& key,
    const SideKeys& sideKeys) {
  return joinSideSets(
      key,
      Join::emittedOnceSides(
          key.joinType, key.left, key.right, key.leftKeys, key.rightKeys),
      sideKeys);
}

// The colocated sets of each side the join preserves and does not replicate
// hold for the output: a row of such a side is on one task, and the join emits
// all of that row's outputs there.
QGVector<PlanObjectSet> joinColocatedSets(const Join::Key& key) {
  return joinSideSets(key, Join::preservedSides(key.joinType), [](NodeCP side) {
    return colocatedSets(side->physicalProperties());
  });
}

RelationalProperties joinRelational(const Join::Key& key) {
  return {.unique = joinUniqueKeys(key, [](NodeCP side) {
            return side->relationalProperties().unique;
          })};
}

} // namespace

Join::Join(Key key, Builder& builder)
    : Node(
          NodeType::kJoin,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.left, key.right},
              [&] {
                return PhysicalProperties{
                    .globalPartition = outputPartitioning(
                        key.joinType,
                        key.left->physicalProperties().globalPartition,
                        key.right->physicalProperties().globalPartition,
                        key.leftKeys,
                        key.rightKeys,
                        PlanObjectSet::fromObjects(key.outputColumns),
                        key.outputColumns,
                        key.effectiveSourceColumns(),
                        builder),
                    .driverPartition = joinDriverPartitioning(key, builder),
                    .driverOrder = joinDriverOrder(
                        key.joinType, key.left, key.outputColumns),
                    // A side's driver-scoped keys need not survive the
                    // join's redistribution of rows across drivers.
                    .globalUnique = joinUniqueKeys(
                        key,
                        [](NodeCP side) {
                          return side->physicalProperties().globalUnique;
                        }),
                    .globalColocated = joinColocatedSets(key)};
              },
              [&] { return joinRelational(key); })),
      inputs_{key.left, key.right},
      joinType_(key.joinType),
      leftKeys_(std::move(key.leftKeys)),
      rightKeys_(std::move(key.rightKeys)),
      filter_(std::move(key.filter)),
      nullAware_(key.nullAware),
      nullAsValue_(key.nullAsValue),
      keyShipping_(key.keyShipping),
      sourceColumns_(key.effectiveSourceColumns()) {
  VELOX_CHECK_NOT_NULL(inputs_[0]);
  VELOX_CHECK_NOT_NULL(inputs_[1]);
  VELOX_CHECK_EQ(leftKeys_.size(), rightKeys_.size());
  if (placed()) {
    // An input replicated on every worker joins one that is not only when each
    // output row is tied to a row of the other input.
    const bool leftReplicated =
        inputs_[0]->physicalProperties().globalPartition.is(
            PartitionKind::kBroadcast);
    const bool rightReplicated =
        inputs_[1]->physicalProperties().globalPartition.is(
            PartitionKind::kBroadcast);
    VELOX_CHECK(
        keepsReplicatedInputs(joinType_, leftReplicated, rightReplicated),
        "Join cannot keep rows of an input replicated on every worker: {}",
        joinTypeName());
  }
  VELOX_CHECK_EQ(sourceColumns_.size(), outputColumns().size());
  const PlanObjectSet leftColumns =
      PlanObjectSet::fromObjects(inputs_[0]->outputColumns());
  const PlanObjectSet rightColumns =
      PlanObjectSet::fromObjects(inputs_[1]->outputColumns());
  PlanObjectSet available = leftColumns;
  available.unionSet(rightColumns);
  for (size_t i = 0; i < sourceColumns_.size(); ++i) {
    if ((joinType_ == velox::core::JoinType::kLeftSemiProject ||
         joinType_ == velox::core::JoinType::kRightSemiProject) &&
        i + 1 == sourceColumns_.size()) {
      VELOX_CHECK(
          sourceColumns_[i] == outputColumns()[i],
          "Join mark output must supply itself");
      continue;
    }
    VELOX_CHECK(
        available.contains(sourceColumns_[i]),
        "Join source column must come from an input. Output: {}. Source: {}",
        outputColumns()[i]->toString(),
        sourceColumns_[i]->toString());
    const bool sourcePreserved = preservesSource(
        joinType_, sourceColumns_[i], leftColumns, rightColumns);
    VELOX_CHECK(
        sourcePreserved || outputColumns()[i] != sourceColumns_[i],
        "A null-extended Join output must have a fresh identity: {}",
        outputColumns()[i]->toString());
  }
  if (nullAware_) {
    VELOX_CHECK(
        joinType_ == velox::core::JoinType::kAnti ||
            joinType_ == velox::core::JoinType::kLeftSemiProject ||
            joinType_ == velox::core::JoinType::kRightSemiProject,
        "nullAware only valid for kAnti / kLeftSemiProject / kRightSemiProject, got: {}",
        joinType_);
    // Velox forbids a null-aware right semi project that also carries an
    // internal filter (velox PlanNode.h). The negated-mark filter of a
    // reversed antijoin is a separate FilterNode, not this internal filter.
    VELOX_CHECK(
        joinType_ != velox::core::JoinType::kRightSemiProject ||
            filter_.empty(),
        "Null-aware kRightSemiProject does not support an internal filter");
  }
  VELOX_CHECK(
      !(nullAware_ && nullAsValue_),
      "nullAware and nullAsValue are mutually exclusive");

  if (projectsMark(joinType_)) {
    VELOX_CHECK(
        !outputColumns().empty(),
        "A semi-project join must output its mark: {}",
        joinTypeName());
    VELOX_CHECK_EQ(
        outputColumns().back()->value().type->kind(),
        velox::TypeKind::BOOLEAN,
        "A semi-project join must output its mark last: {}",
        joinTypeName());
  }
}

Join::Sides Join::preservedSides(velox::core::JoinType joinType) {
  using JoinType = velox::core::JoinType;
  switch (joinType) {
    case JoinType::kInner:
      return {.left = true, .right = true};
    case JoinType::kLeft:
    case JoinType::kLeftSemiFilter:
    case JoinType::kCountingLeftSemiFilter:
    case JoinType::kLeftSemiProject:
    case JoinType::kAnti:
    case JoinType::kCountingAnti:
      return {.left = true};
    case JoinType::kRight:
    case JoinType::kRightSemiFilter:
    case JoinType::kRightSemiProject:
    case JoinType::kRightAnti:
      return {.right = true};
    case JoinType::kFull:
      return {};
    case JoinType::kNumJoinTypes:
      break;
  }
  VELOX_UNREACHABLE();
}

namespace {
// True when some unique key of 'node' satisfies 'matches'. Reads the relational
// unique keys before placement and the global ones after.
template <typename Predicate>
bool anyUniqueKey(NodeCP node, Predicate matches) {
  if (node->placed()) {
    return std::ranges::any_of(
        node->physicalProperties().globalUnique, matches);
  }
  return std::ranges::any_of(node->relationalProperties().unique, matches);
}

// True when 'node' has at most one row for each value of 'keys': some unique
// key is a subset of the column keys. Keys that are not columns only refine
// the values, so they are ignored.
bool uniqueOn(NodeCP node, const ExprVector& keys) {
  VELOX_CHECK_GT(keys.size(), 0, "Unique key check must have keys");
  PlanObjectSet columns;
  for (ExprCP key : keys) {
    if (key->is(PlanType::kColumnExpr)) {
      columns.add(key);
    }
  }
  return anyUniqueKey(node, [&](const PlanObjectSet& unique) {
    return unique.isSubset(columns);
  });
}
} // namespace

bool Node::atMostOneRow() const {
  return anyUniqueKey(
      this, [](const PlanObjectSet& unique) { return unique.empty(); });
}

Join::Sides Join::emittedOnceSides(
    velox::core::JoinType joinType,
    NodeCP left,
    NodeCP right,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys) {
  using JoinType = velox::core::JoinType;
  // True when 'side' has at most one row for each value of 'keys'. A cross
  // join has no keys and matches every row of 'side'.
  const auto matchesAtMostOne = [](NodeCP side, const ExprVector& keys) {
    return keys.empty() ? side->atMostOneRow() : uniqueOn(side, keys);
  };
  switch (joinType) {
    case JoinType::kInner:
      return {
          .left = matchesAtMostOne(right, rightKeys),
          .right = matchesAtMostOne(left, leftKeys)};
    case JoinType::kLeft:
      return {.left = matchesAtMostOne(right, rightKeys)};
    case JoinType::kRight:
      return {.right = matchesAtMostOne(left, leftKeys)};
    case JoinType::kLeftSemiFilter:
    case JoinType::kLeftSemiProject:
    case JoinType::kAnti:
      return {.left = true};
    case JoinType::kRightSemiFilter:
    case JoinType::kRightSemiProject:
    case JoinType::kRightAnti:
      return {.right = true};
    case JoinType::kFull:
    case JoinType::kCountingLeftSemiFilter:
    case JoinType::kCountingAnti:
      return {};
    case JoinType::kNumJoinTypes:
      break;
  }
  VELOX_UNREACHABLE();
}

Partitioning IndexLookupJoin::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return retainedPartition(inputPartitions[0], outputColumns());
}

IndexLookupJoin::IndexLookupJoin(Key key)
    : Node(
          NodeType::kIndexLookupJoin,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.probe},
              [&] {
                return PhysicalProperties{
                    .globalPartition = retainedPartition(
                        key.probe->physicalProperties().globalPartition,
                        key.outputColumns),
                    .driverPartition = retainedPartition(
                        key.probe->physicalProperties().driverPartition,
                        key.outputColumns)};
              },
              [] { return RelationalProperties{}; })),
      probe_(key.probe),
      lookupTable_(key.lookupTable),
      index_(key.index),
      lookupOutputColumns_(std::move(key.lookupOutputColumns)),
      lookupHandle_(key.lookupHandle),
      joinType_(key.joinType),
      probeKeys_(std::move(key.probeKeys)),
      lookupKeys_(std::move(key.lookupKeys)),
      filter_(std::move(key.filter)),
      sourceColumns_(std::move(key.sourceColumns)) {
  VELOX_CHECK_NOT_NULL(probe_);
  VELOX_CHECK_NOT_NULL(lookupTable_);
  VELOX_CHECK_NOT_NULL(index_);
  VELOX_CHECK_NOT_NULL(lookupHandle_);
  VELOX_CHECK(
      joinType_ == velox::core::JoinType::kInner ||
          joinType_ == velox::core::JoinType::kLeft,
      "Index lookup supports only inner and left joins");
  VELOX_CHECK(!probeKeys_.empty());
  VELOX_CHECK_EQ(probeKeys_.size(), lookupKeys_.size());
  VELOX_CHECK_EQ(sourceColumns_.size(), outputColumns().size());
  VELOX_CHECK(index_->distribution.partitionKeys().empty());

  const auto probeColumns = PlanObjectSet::fromObjects(probe_->outputColumns());
  const auto lookupColumns = PlanObjectSet::fromObjects(lookupOutputColumns_);
  for (ColumnCP column : lookupOutputColumns_) {
    VELOX_CHECK(
        lookupHandle_->columnHandles.contains(column),
        "Index lookup reads a column the connector handle was not built for: {}",
        column->name());
  }
  PlanObjectSet available{probeColumns};
  available.unionSet(lookupColumns);
  for (ExprCP keyExpr : probeKeys_) {
    VELOX_CHECK(keyExpr->columns().isSubset(probeColumns));
  }
  const auto& layoutKeys = index_->layout->lookupKeys();
  VELOX_CHECK_LE(lookupKeys_.size(), layoutKeys.size());
  for (size_t i = 0; i < lookupKeys_.size(); ++i) {
    VELOX_CHECK(lookupKeys_[i]->relation() == lookupTable_);
    VELOX_CHECK_EQ(lookupKeys_[i]->name(), layoutKeys[i]->name());
  }
  for (ExprCP conjunct : filter_) {
    VELOX_CHECK(conjunct->columns().isSubset(available));
  }
  for (ColumnCP source : sourceColumns_) {
    VELOX_CHECK(available.contains(source));
  }
}

size_t IndexLookupJoin::KeyHash::operator()(const IndexLookupJoin* node) const {
  return hashOf(
      node->probe(),
      node->lookupTable(),
      node->index(),
      node->lookupOutputColumns(),
      node->lookupHandle(),
      node->joinType(),
      node->probeKeys(),
      node->lookupKeys(),
      node->filter(),
      node->outputColumns(),
      node->sourceColumns());
}

size_t IndexLookupJoin::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.probe,
      key.lookupTable,
      key.index,
      key.lookupOutputColumns,
      key.lookupHandle,
      key.joinType,
      key.probeKeys,
      key.lookupKeys,
      key.filter,
      key.outputColumns,
      key.sourceColumns);
}

bool IndexLookupJoin::KeyEq::operator()(
    const IndexLookupJoin* left,
    const IndexLookupJoin* right) const {
  return left->probe() == right->probe() &&
      left->lookupTable() == right->lookupTable() &&
      left->index() == right->index() &&
      left->lookupOutputColumns() == right->lookupOutputColumns() &&
      left->lookupHandle() == right->lookupHandle() &&
      left->joinType() == right->joinType() &&
      left->probeKeys() == right->probeKeys() &&
      left->lookupKeys() == right->lookupKeys() &&
      left->filter() == right->filter() &&
      left->outputColumns() == right->outputColumns() &&
      left->sourceColumns() == right->sourceColumns();
}

bool IndexLookupJoin::KeyEq::operator()(
    const Key& key,
    const IndexLookupJoin* node) const {
  return key.probe == node->probe() && key.lookupTable == node->lookupTable() &&
      key.index == node->index() &&
      key.lookupOutputColumns == node->lookupOutputColumns() &&
      key.lookupHandle == node->lookupHandle() &&
      key.joinType == node->joinType() && key.probeKeys == node->probeKeys() &&
      key.lookupKeys == node->lookupKeys() && key.filter == node->filter() &&
      key.outputColumns == node->outputColumns() &&
      key.sourceColumns == node->sourceColumns();
}

bool IndexLookupJoin::KeyEq::operator()(
    const IndexLookupJoin* node,
    const Key& key) const {
  return (*this)(key, node);
}

namespace {

// A vector search keeps each probe row's columns unchanged in every row it
// outputs for it, as an inner or left join does, so it places its output as
// such a join places its own.
Partitioning vectorSearchPartitioning(
    velox::core::JoinType joinType,
    const Partitioning& probePartitioning,
    const Partitioning& buildPartitioning,
    const ExprVector& probeKeys,
    const ExprVector& buildKeys,
    const ColumnVector& outputColumns,
    const ColumnVector& sourceColumns,
    Builder& builder) {
  return Join::outputPartitioning(
      joinType,
      probePartitioning,
      buildPartitioning,
      probeKeys,
      buildKeys,
      PlanObjectSet::fromObjects(outputColumns),
      outputColumns,
      sourceColumns,
      builder);
}

} // namespace

Partitioning VectorSearch::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& builder) const {
  return vectorSearchPartitioning(
      joinType_,
      inputPartitions[0],
      inputPartitions[1],
      leftKeys_,
      rightKeys_,
      outputColumns(),
      sourceColumns_,
      builder);
}

VectorSearch::VectorSearch(Key key, Builder& builder)
    : Node(
          NodeType::kVectorSearch,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.left, key.right},
              [&] {
                return PhysicalProperties{
                    .globalPartition = vectorSearchPartitioning(
                        key.joinType,
                        key.left->physicalProperties().globalPartition,
                        key.right->physicalProperties().globalPartition,
                        key.leftKeys,
                        key.rightKeys,
                        key.outputColumns,
                        key.sourceColumns,
                        builder),
                    // The search outputs the entries of one index at a time,
                    // so rows leave in no particular order or driver.
                    .driverPartition =
                        Partitioning::unspecified(PropertyScope::kDriver)};
              },
              [] { return RelationalProperties{}; })),
      inputs_{key.left, key.right},
      joinType_(key.joinType),
      leftKeys_(std::move(key.leftKeys)),
      rightKeys_(std::move(key.rightKeys)),
      embedding_(key.embedding),
      index_(key.index),
      metric_(key.metric),
      k_(key.k),
      numProbes_(key.numProbes),
      indexName_(key.indexName),
      searchOptions_(std::move(key.searchOptions)),
      id_(key.id),
      score_(key.score),
      sourceColumns_(std::move(key.sourceColumns)),
      indexSide_(key.indexSide) {
  VELOX_CHECK(
      joinType_ == velox::core::JoinType::kInner ||
          joinType_ == velox::core::JoinType::kLeft,
      "Vector search supports only inner and left joins: {}",
      joinType_);
  if (indexSide_ == IndexSide::kProbe) {
    VELOX_CHECK_EQ(
        joinType_,
        velox::core::JoinType::kInner,
        "A vector search with its indexes on the left must be an inner join");
    VELOX_CHECK(
        searchesIndexes(),
        "A search of rows must have its candidates on the right");
  }
  VELOX_CHECK_EQ(leftKeys_.size(), rightKeys_.size());
  VELOX_CHECK_GE(k_, 1);
  VELOX_CHECK_EQ(sourceColumns_.size(), outputColumns().size());

  const auto leftColumns =
      PlanObjectSet::fromObjects(inputs_[0]->outputColumns());
  const auto rightColumns =
      PlanObjectSet::fromObjects(inputs_[1]->outputColumns());
  for (ExprCP key : leftKeys_) {
    VELOX_CHECK(key->columns().isSubset(leftColumns));
  }
  for (ExprCP key : rightKeys_) {
    VELOX_CHECK(key->columns().isSubset(rightColumns));
  }
  const bool indexesOnRight = indexSide_ == IndexSide::kBuild;
  const auto& queryColumns = indexesOnRight ? leftColumns : rightColumns;
  const auto& indexColumns = indexesOnRight ? rightColumns : leftColumns;
  VELOX_CHECK(queryColumns.contains(embedding_));
  VELOX_CHECK(indexColumns.contains(index_));
  if (!searchesIndexes()) {
    VELOX_CHECK(index_->value().type->equivalent(*velox::ARRAY(velox::REAL())));
  } else {
    VELOX_CHECK(index_->value().type->equivalent(*velox::VECTOR_INDEX()));
    VELOX_CHECK(!numProbes_.has_value());
    VELOX_CHECK(!indexName_.has_value());
  }

  if (placed()) {
    // Each output row is tied to one left row and one right row, as in a join
    // of the same type, so the search replicates an input as such a join does.
    const bool leftReplicated =
        inputs_[0]->physicalProperties().globalPartition.is(
            PartitionKind::kBroadcast);
    const bool rightReplicated =
        inputs_[1]->physicalProperties().globalPartition.is(
            PartitionKind::kBroadcast);
    VELOX_CHECK(
        Join::keepsReplicatedInputs(joinType_, leftReplicated, rightReplicated),
        "Vector search cannot keep rows of an input replicated on every worker: {}",
        joinType_);
  }

  for (size_t i = 0; i < sourceColumns_.size(); ++i) {
    ColumnCP source = sourceColumns_[i];
    if (source == id_ || source == score_) {
      VELOX_CHECK(
          outputColumns()[i] == source,
          "Vector search id and score must supply themselves: {}",
          source->toString());
      continue;
    }
    VELOX_CHECK(
        leftColumns.contains(source) || rightColumns.contains(source),
        "Vector search source column must come from an input: {}",
        source->toString());
    VELOX_CHECK(
        !searchesIndexes() || source != index_,
        "Vector search cannot output its index column: {}",
        source->toString());
    VELOX_CHECK(
        joinType_ == velox::core::JoinType::kInner ||
            queryColumns.contains(source) || outputColumns()[i] != source,
        "A null-extended vector search output must have a fresh identity: {}",
        outputColumns()[i]->toString());
  }
}

VectorSearch::Key VectorSearch::key() const {
  return {
      .left = left(),
      .right = right(),
      .joinType = joinType_,
      .leftKeys = leftKeys_,
      .rightKeys = rightKeys_,
      .embedding = embedding_,
      .index = index_,
      .metric = metric_,
      .k = k_,
      .numProbes = numProbes_,
      .indexName = indexName_,
      .searchOptions = searchOptions_,
      .id = id_,
      .score = score_,
      .outputColumns = outputColumns(),
      .sourceColumns = sourceColumns_,
      .indexSide = indexSide_,
  };
}

size_t VectorSearch::KeyHash::operator()(const VectorSearch* node) const {
  return hashOf(
      node->left(),
      node->right(),
      node->joinType(),
      node->leftKeys(),
      node->rightKeys(),
      node->embedding(),
      node->index(),
      node->metric(),
      node->k(),
      node->numProbes(),
      node->indexName(),
      node->id(),
      node->score(),
      node->outputColumns(),
      node->sourceColumns(),
      node->indexSide());
}

size_t VectorSearch::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.left,
      key.right,
      key.joinType,
      key.leftKeys,
      key.rightKeys,
      key.embedding,
      key.index,
      key.metric,
      key.k,
      key.numProbes,
      key.indexName,
      key.id,
      key.score,
      key.outputColumns,
      key.sourceColumns,
      key.indexSide);
}

bool VectorSearch::KeyEq::operator()(
    const VectorSearch* lhs,
    const VectorSearch* rhs) const {
  return lhs->left() == rhs->left() && lhs->right() == rhs->right() &&
      lhs->joinType() == rhs->joinType() &&
      lhs->leftKeys() == rhs->leftKeys() &&
      lhs->rightKeys() == rhs->rightKeys() &&
      lhs->embedding() == rhs->embedding() && lhs->index() == rhs->index() &&
      lhs->metric() == rhs->metric() && lhs->k() == rhs->k() &&
      lhs->numProbes() == rhs->numProbes() &&
      lhs->indexName() == rhs->indexName() &&
      lhs->searchOptions() == rhs->searchOptions() && lhs->id() == rhs->id() &&
      lhs->score() == rhs->score() &&
      lhs->outputColumns() == rhs->outputColumns() &&
      lhs->sourceColumns() == rhs->sourceColumns() &&
      lhs->indexSide() == rhs->indexSide();
}

bool VectorSearch::KeyEq::operator()(const Key& key, const VectorSearch* node)
    const {
  return key.left == node->left() && key.right == node->right() &&
      key.joinType == node->joinType() && key.leftKeys == node->leftKeys() &&
      key.rightKeys == node->rightKeys() &&
      key.embedding == node->embedding() && key.index == node->index() &&
      key.metric == node->metric() && key.k == node->k() &&
      key.numProbes == node->numProbes() &&
      key.indexName == node->indexName() &&
      key.searchOptions == node->searchOptions() && key.id == node->id() &&
      key.score == node->score() &&
      key.outputColumns == node->outputColumns() &&
      key.sourceColumns == node->sourceColumns() &&
      key.indexSide == node->indexSide();
}

bool VectorSearch::KeyEq::operator()(const VectorSearch* node, const Key& key)
    const {
  return (*this)(key, node);
}

// static
bool Join::canSwapInputs(velox::core::JoinType joinType) {
  return joinType == velox::core::JoinType::kInner ||
      joinType == velox::core::JoinType::kLeft ||
      joinType == velox::core::JoinType::kRight ||
      joinType == velox::core::JoinType::kFull;
}

// static
Join::Sides Join::loopInvariantSide(
    velox::core::JoinType joinType,
    bool hasKeys,
    bool nullAsValue,
    Sides readsState) {
  if (joinType == velox::core::JoinType::kInner && hasKeys && !nullAsValue &&
      readsState.left != readsState.right) {
    return {.left = !readsState.left, .right = !readsState.right};
  }
  return {};
}

// static
bool Join::canBuildLoopInvariant(
    velox::core::JoinType joinType,
    const ExprVector& rightKeys,
    bool nullAsValue,
    NodeCP left,
    NodeCP right) {
  if (!loopInvariantSide(
           joinType,
           !rightKeys.empty(),
           nullAsValue,
           {.left = !left->requiredStates().empty(),
            .right = !right->requiredStates().empty()})
           .right) {
    return false;
  }
  folly::F14FastSet<ExprCP> distinct;
  return std::ranges::all_of(rightKeys, [&](ExprCP key) {
    return key->is(PlanType::kColumnExpr) && distinct.insert(key).second;
  });
}

// static
Join::Sides Join::singleRowBuildSide(
    velox::core::JoinType joinType,
    bool hasKeys,
    NodeCP left,
    NodeCP right) {
  if (joinType != velox::core::JoinType::kInner || hasKeys) {
    return {};
  }
  const bool leftOneRow = left->atMostOneRow();
  const bool rightOneRow = right->atMostOneRow();
  if (leftOneRow == rightOneRow) {
    return {};
  }
  return {.left = leftOneRow, .right = rightOneRow};
}

void Join::Key::swapInputs() {
  VELOX_CHECK(
      Join::canSwapInputs(joinType),
      "Join inputs cannot be exchanged while preserving output: {}",
      velox::core::JoinTypeName::toName(joinType));
  std::swap(left, right);
  std::swap(leftKeys, rightKeys);
  joinType = Join::swapType(joinType);
  switch (keyShipping) {
    case KeyShipping::kLeft:
      keyShipping = KeyShipping::kRight;
      break;
    case KeyShipping::kRight:
      keyShipping = KeyShipping::kLeft;
      break;
    case KeyShipping::kNone:
      break;
  }
}

Join::Key Join::key() const {
  return {
      .left = left(),
      .right = right(),
      .joinType = joinType_,
      .leftKeys = leftKeys_,
      .rightKeys = rightKeys_,
      .filter = filter_,
      .nullAware = nullAware_,
      .nullAsValue = nullAsValue_,
      .outputColumns = outputColumns(),
      .sourceColumns = sourceColumns_,
      .keyShipping = keyShipping_,
  };
}

velox::core::JoinType Join::swapType(velox::core::JoinType joinType) {
  using JoinType = velox::core::JoinType;
  switch (joinType) {
    case JoinType::kInner:
    case JoinType::kFull:
    // Multiset intersection: exchanging the operands yields the same operation.
    case JoinType::kCountingLeftSemiFilter:
      return joinType;
    case JoinType::kLeft:
      return JoinType::kRight;
    case JoinType::kRight:
      return JoinType::kLeft;
    case JoinType::kLeftSemiFilter:
      return JoinType::kRightSemiFilter;
    case JoinType::kRightSemiFilter:
      return JoinType::kLeftSemiFilter;
    case JoinType::kLeftSemiProject:
      return JoinType::kRightSemiProject;
    case JoinType::kRightSemiProject:
      return JoinType::kLeftSemiProject;
    default:
      VELOX_UNREACHABLE(
          "Join type has no swapped representation: {}",
          velox::core::JoinTypeName::toName(joinType));
  }
}

bool Join::canBroadcastBuild(velox::core::JoinType joinType) {
  using JoinType = velox::core::JoinType;
  return joinType == JoinType::kInner || joinType == JoinType::kLeft ||
      joinType == JoinType::kLeftSemiFilter ||
      joinType == JoinType::kLeftSemiProject || joinType == JoinType::kAnti;
}

std::optional<Join::HashPartitionKeys> Join::hashPartitionKeys(
    bool nullAware,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    const ExprVector& filter,
    const PlanObjectSet& leftColumns,
    const PlanObjectSet& rightColumns) {
  HashPartitionKeys joinKeys{
      .leftKeys = leftKeys,
      .rightKeys = rightKeys,
      .replicateNullsAndAny = nullAware,
  };
  if (!nullAware) {
    return joinKeys;
  }
  // A deterministic conjunct that reads no right column accepts every right
  // row or none.
  ExprVector rightFilter;
  for (ExprCP conjunct : filter) {
    if (conjunct->containsNonDeterministic() ||
        conjunct->columns().hasIntersection(rightColumns)) {
      rightFilter.push_back(conjunct);
    }
  }
  if (rightFilter.empty()) {
    return joinKeys;
  }
  JoinCondition::Split split = JoinCondition::splitEquiKeys(
      rightFilter, leftColumns, rightColumns, /*notDistinctFromKeys=*/false);
  if (split.leftKeys.empty()) {
    return std::nullopt;
  }
  return HashPartitionKeys{
      .leftKeys = std::move(split.leftKeys),
      .rightKeys = std::move(split.rightKeys),
  };
}

bool Join::canBroadcastProbe(velox::core::JoinType joinType) {
  using JoinType = velox::core::JoinType;
  return joinType == JoinType::kInner || joinType == JoinType::kRight ||
      joinType == JoinType::kRightSemiFilter ||
      joinType == JoinType::kRightSemiProject ||
      joinType == JoinType::kRightAnti;
}

// static
bool Join::keepsReplicatedInputs(
    velox::core::JoinType joinType,
    bool leftReplicated,
    bool rightReplicated) {
  return leftReplicated == rightReplicated ||
      (rightReplicated && canBroadcastBuild(joinType)) ||
      (leftReplicated && canBroadcastProbe(joinType));
}

bool Join::isKnownEmpty(
    velox::core::JoinType joinType,
    bool leftIsKnownEmpty,
    bool rightIsKnownEmpty) {
  using JoinType = velox::core::JoinType;
  switch (joinType) {
    case JoinType::kInner:
    case JoinType::kLeftSemiFilter:
    case JoinType::kCountingLeftSemiFilter:
    case JoinType::kRightSemiFilter:
      return leftIsKnownEmpty || rightIsKnownEmpty;
    case JoinType::kLeft:
    case JoinType::kLeftSemiProject:
    case JoinType::kAnti:
    case JoinType::kCountingAnti:
      return leftIsKnownEmpty;
    case JoinType::kRight:
    case JoinType::kRightSemiProject:
    case JoinType::kRightAnti:
      return rightIsKnownEmpty;
    case JoinType::kFull:
      return leftIsKnownEmpty && rightIsKnownEmpty;
    case JoinType::kNumJoinTypes:
      break;
  }
  VELOX_UNREACHABLE();
}

namespace {

// Whether values of 'type' that compare equal are also indistinguishable, so
// that either operand order of a coalesce over them yields the same value.
// REAL and DOUBLE compare -0.0 equal to 0.0 while hashing differently, and a
// custom comparison can equate any two representations.
bool supportsCoalesceKey(TypeCP type) {
  if (type->kind() == velox::TypeKind::REAL ||
      type->kind() == velox::TypeKind::DOUBLE ||
      type->providesCustomComparison()) {
    return false;
  }
  for (size_t i = 0; i < type->size(); ++i) {
    if (!supportsCoalesceKey(type->childAt(i).get())) {
      return false;
    }
  }
  return true;
}

// The partitioning a full join retains. Both inputs must be co-partitioned on
// the pairs they join on, so that the coalesce of a pair holds the value that
// placed every output row.
Partitioning fullJoinPartitioning(
    const Partitioning& leftPartitioning,
    const Partitioning& rightPartitioning,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    const PlanObjectSet& outputColumns,
    const ColumnVector& joinOutputColumns,
    const ColumnVector& joinSourceColumns,
    Builder& builder) {
  // A keyless full join has no pair to coalesce, so nothing places its rows.
  if (leftKeys.empty()) {
    return Partitioning::unspecified(leftPartitioning.scope);
  }
  if (leftPartitioning.kind != PartitionKind::kPartitioned ||
      rightPartitioning.kind != PartitionKind::kPartitioned ||
      leftPartitioning.replicateNullsAndAny ||
      rightPartitioning.replicateNullsAndAny ||
      leftPartitioning.keys.size() != rightPartitioning.keys.size()) {
    return Partitioning::unspecified(leftPartitioning.scope);
  }
  const auto partitionType = Partitioning::commonJoinPartitionType(
      leftPartitioning.partitionType, rightPartitioning.partitionType);
  if (!partitionType.has_value()) {
    return Partitioning::unspecified(leftPartitioning.scope);
  }

  ExprVector keys;
  keys.reserve(leftPartitioning.keys.size());
  ExprFactory exprs{builder};
  ExprVector joinOutputExpressions;
  appendAll(joinOutputExpressions, joinOutputColumns);
  // Map each pair of co-partitioned keys to the same join equality.
  for (size_t i = 0; i < leftPartitioning.keys.size(); ++i) {
    std::optional<size_t> joinKeyIndex;
    for (size_t j = 0; j < leftKeys.size(); ++j) {
      if (leftPartitioning.keys[i]->sameOrEqual(*leftKeys[j]) &&
          rightPartitioning.keys[i]->sameOrEqual(*rightKeys[j])) {
        joinKeyIndex = j;
        break;
      }
    }
    if (!joinKeyIndex.has_value()) {
      return Partitioning::unspecified(leftPartitioning.scope);
    }
    const ExprCP leftKey = exprs.substitute(
        leftKeys[*joinKeyIndex], joinSourceColumns, joinOutputExpressions);
    const ExprCP rightKey = exprs.substitute(
        rightKeys[*joinKeyIndex], joinSourceColumns, joinOutputExpressions);
    // Null padding must make the missing side's key NULL so that the coalesce
    // selects the key from the row's surviving side.
    if (leftKey->containsNonDefaultNullBehavior() ||
        rightKey->containsNonDefaultNullBehavior() ||
        leftKey->value().type != rightKey->value().type ||
        !supportsCoalesceKey(leftKey->value().type)) {
      return Partitioning::unspecified(leftPartitioning.scope);
    }
    const ExprCP key = builder.canonicalizeCoalesce(leftKey, rightKey);
    if (!outputColumns.containsColumns(key)) {
      return Partitioning::unspecified(leftPartitioning.scope);
    }
    keys.push_back(key);
  }

  return partitionType->connectorType == nullptr
      ? Partitioning::hash(leftPartitioning.scope, keys)
      : Partitioning::connectorHash(
            leftPartitioning.scope, keys, partitionType->connectorType);
}

} // namespace

Partitioning Join::outputPartitioning(
    velox::core::JoinType joinType,
    const Partitioning& leftPartitioning,
    const Partitioning& rightPartitioning,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    const PlanObjectSet& outputColumns,
    const ColumnVector& joinOutputColumns,
    const ColumnVector& joinSourceColumns,
    Builder& builder) {
  VELOX_CHECK_EQ(leftKeys.size(), rightKeys.size());

  // Both inputs sit on one task, so the join runs there and leaves its output
  // there. Holds for every join type, including the ones that preserve neither
  // side.
  if (leftPartitioning.is(PartitionKind::kGather) &&
      rightPartitioning.is(PartitionKind::kGather)) {
    return Partitioning::gather(leftPartitioning.scope);
  }
  // Both inputs are on every worker, so the join runs on each worker over all
  // the rows and its output is on every worker too.
  if (leftPartitioning.is(PartitionKind::kBroadcast) &&
      rightPartitioning.is(PartitionKind::kBroadcast)) {
    return leftPartitioning.dropOrder();
  }

  if (joinType == velox::core::JoinType::kFull) {
    return fullJoinPartitioning(
        leftPartitioning,
        rightPartitioning,
        leftKeys,
        rightKeys,
        outputColumns,
        joinOutputColumns,
        joinSourceColumns,
        builder);
  }

  const auto preserved = preservedSides(joinType);
  if (!preserved.left && !preserved.right) {
    return Partitioning::unspecified(leftPartitioning.scope);
  }
  // A left input replicated on every worker joins the right input where the
  // right input's rows are, so the output follows the right input.
  const bool fromLeft = preserved.left &&
      !(preserved.right && leftPartitioning.is(PartitionKind::kBroadcast));
  const Partitioning& source = fromLeft ? leftPartitioning : rightPartitioning;
  const Partitioning& other = fromLeft ? rightPartitioning : leftPartitioning;
  Partitioning output = source.dropOrder();

  if (output.kind != PartitionKind::kPartitioned) {
    return output;
  }

  if (output.partitionType != nullptr && other.partitionType != nullptr) {
    const auto commonType = Partitioning::commonJoinPartitionType(
        output.partitionType, other.partitionType);
    if (!commonType.has_value()) {
      return Partitioning::unspecified(source.scope);
    }
    output.partitionType = commonType->connectorType;
  }

  if (outputColumns.containsAll(output.keys)) {
    return output;
  }

  if (joinType != velox::core::JoinType::kInner) {
    return Partitioning::unspecified(source.scope);
  }

  ExprVector outputKeys;
  outputKeys.reserve(output.keys.size());
  for (ExprCP key : output.keys) {
    if (outputColumns.containsColumns(key)) {
      outputKeys.push_back(key);
      continue;
    }
    ExprCP survivingKey = survivingEquiKey(key, outputColumns);
    if (survivingKey == nullptr) {
      return Partitioning::unspecified(source.scope);
    }
    outputKeys.push_back(survivingKey);
  }
  output.keys = std::move(outputKeys);
  return output;
}

ColumnCP Join::markColumn() const {
  VELOX_CHECK(
      projectsMark(joinType_),
      "Only a semi-project join projects a mark: {}",
      joinTypeName());
  return outputColumns().back();
}

size_t Join::KeyHash::operator()(const Join* node) const {
  return hashOf(
      node->left(),
      node->right(),
      node->joinType(),
      node->leftKeys(),
      node->rightKeys(),
      node->filter(),
      node->outputColumns(),
      node->sourceColumns(),
      node->nullAware(),
      node->nullAsValue(),
      node->keyShipping());
}

size_t Join::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.left,
      key.right,
      key.joinType,
      key.leftKeys,
      key.rightKeys,
      key.filter,
      key.outputColumns,
      key.effectiveSourceColumns(),
      key.nullAware,
      key.nullAsValue,
      key.keyShipping);
}

bool Join::KeyEq::operator()(const Join* left, const Join* right) const {
  return left->left() == right->left() && left->right() == right->right() &&
      left->joinType() == right->joinType() &&
      left->leftKeys() == right->leftKeys() &&
      left->rightKeys() == right->rightKeys() &&
      left->filter() == right->filter() &&
      left->nullAware() == right->nullAware() &&
      left->nullAsValue() == right->nullAsValue() &&
      left->keyShipping() == right->keyShipping() &&
      left->outputColumns() == right->outputColumns() &&
      left->sourceColumns() == right->sourceColumns();
}

bool Join::KeyEq::operator()(const Key& key, const Join* node) const {
  return key.left == node->left() && key.right == node->right() &&
      key.joinType == node->joinType() && key.leftKeys == node->leftKeys() &&
      key.rightKeys == node->rightKeys() && key.filter == node->filter() &&
      key.nullAware == node->nullAware() &&
      key.nullAsValue == node->nullAsValue() &&
      key.keyShipping == node->keyShipping() &&
      key.outputColumns == node->outputColumns() &&
      key.effectiveSourceColumns() == node->sourceColumns();
}

bool Join::KeyEq::operator()(const Join* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning Inference::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

Inference::Inference(Key key)
    : Node(
          NodeType::kInference,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return rankedPhysical(key.input, /*partitionKeys=*/{}); },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      call_(key.call),
      result_(key.result) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NOT_NULL(call_);
  VELOX_CHECK_NOT_NULL(result_);
  VELOX_CHECK_EQ(
      this->outputColumns().size(), input_->outputColumns().size() + 1);
}

size_t Inference::KeyHash::operator()(const Inference* node) const {
  return hashOf(
      node->input(), node->call(), node->result(), node->outputColumns());
}

size_t Inference::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.call, key.result, key.outputColumns);
}

bool Inference::KeyEq::operator()(const Inference* left, const Inference* right)
    const {
  return left->input() == right->input() && left->call() == right->call() &&
      left->result() == right->result() &&
      left->outputColumns() == right->outputColumns();
}

bool Inference::KeyEq::operator()(const Key& key, const Inference* node) const {
  return key.input == node->input() && key.call == node->call() &&
      key.result == node->result() &&
      key.outputColumns == node->outputColumns();
}

bool Inference::KeyEq::operator()(const Inference* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning PythonCall::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

// static
bool PythonCall::canRead(const Call& reader, const Call& producer) {
  const bool readerUnderTry = reader.nullOnError || reader.nested;
  if (producer.nested) {
    return readerUnderTry;
  }
  return !readerUnderTry && !producer.nullOnError &&
      producer.function->deterministic;
}

// static
ColumnVector PythonCall::outputColumnsIn(
    NodeCP input,
    const QGVector<Call>& calls,
    const PlanObjectSet& columns) {
  ColumnVector outputColumns;
  for (ColumnCP column : input->outputColumns()) {
    if (columns.contains(column)) {
      outputColumns.push_back(column);
    }
  }
  for (const auto& call : calls) {
    if (columns.contains(call.result)) {
      outputColumns.push_back(call.result);
    }
  }
  return outputColumns;
}

PythonCall::PythonCall(Key key)
    : Node(
          NodeType::kPythonCall,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return rankedPhysical(key.input, /*partitionKeys=*/{}); },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      calls_(std::move(key.calls)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!calls_.empty(), "PythonCall must have a call");

  const PlanObjectSet inputColumns =
      PlanObjectSet::fromObjects(input_->outputColumns());
  const auto& first = *calls_.front().function;
  // The calls so far, by result, and how many calls read each.
  folly::F14FastMap<ColumnCP, const Call*> produced;
  folly::F14FastMap<ColumnCP, int32_t> numReaders;
  // The first call of each name.
  folly::F14FastMap<Name, const Call*> named;
  for (const auto& call : calls_) {
    VELOX_CHECK_NOT_NULL(call.function);
    VELOX_CHECK_NOT_NULL(call.name);
    VELOX_CHECK_NOT_NULL(call.result);
    const auto [existing, inserted] = named.emplace(call.name, &call);
    VELOX_CHECK(
        inserted ||
            (existing->second->function == call.function &&
             existing->second->result->value().type ==
                 call.result->value().type),
        "PythonCall calls of one name must call one function with one result type: {}",
        call.name);
    VELOX_CHECK_EQ(
        call.function->environmentUri,
        first.environmentUri,
        "PythonCall calls must share an environment");
    VELOX_CHECK_EQ(
        call.function->pythonVersion,
        first.pythonVersion,
        "PythonCall calls must share a Python version");
    for (ExprCP arg : call.args) {
      if (arg->is(PlanType::kLiteralExpr)) {
        continue;
      }
      VELOX_CHECK(
          arg->is(PlanType::kColumnExpr),
          "PythonCall argument must be a column or a literal: {}",
          arg->toString());
      if (const auto it = produced.find(arg->as<Column>());
          it != produced.end()) {
        VELOX_CHECK(
            canRead(call, *it->second),
            "PythonCall call cannot read this result: {}",
            arg->toString());
        ++numReaders[it->first];
      } else {
        VELOX_CHECK(
            inputColumns.contains(arg),
            "PythonCall argument must be an input column or an earlier result: {}",
            arg->toString());
      }
    }
    produced.emplace(call.result, &call);
  }

  const auto& outputs = this->outputColumns();
  auto output = outputs.begin();
  for (ColumnCP column : input_->outputColumns()) {
    if (output != outputs.end() && *output == column) {
      ++output;
    }
  }
  for (const auto& call : calls_) {
    const bool isOutput = output != outputs.end() && *output == call.result;
    if (isOutput) {
      ++output;
    }
    const auto readers = numReaders.find(call.result);
    if (call.nested) {
      VELOX_CHECK(
          !isOutput && readers != numReaders.end() && readers->second == 1,
          "PythonCall nested call must be read by one call and not output: {}",
          call.result->toString());
    } else {
      VELOX_CHECK(
          isOutput || readers != numReaders.end(),
          "PythonCall result must be an output or read by a later call: {}",
          call.result->toString());
    }
  }
  VELOX_CHECK(
      output == outputs.end(),
      "PythonCall outputs must be input columns in input order, then results "
      "in call order: {}",
      (*output)->toString());
}

size_t PythonCall::KeyHash::operator()(const PythonCall* node) const {
  return (*this)(Key{node->input(), node->calls(), node->outputColumns()});
}

size_t PythonCall::KeyHash::operator()(const Key& key) const {
  size_t hash = hashOf(key.input, key.outputColumns);
  for (const auto& call : key.calls) {
    hash = velox::bits::hashMix(
        hash,
        hashOf(
            call.function,
            call.name,
            call.args,
            call.result,
            call.nullOnError,
            call.nested));
  }
  return hash;
}

bool PythonCall::KeyEq::operator()(
    const PythonCall* left,
    const PythonCall* right) const {
  return left->input() == right->input() && left->calls() == right->calls() &&
      left->outputColumns() == right->outputColumns();
}

bool PythonCall::KeyEq::operator()(const Key& key, const PythonCall* node)
    const {
  return key.input == node->input() && key.calls == node->calls() &&
      key.outputColumns == node->outputColumns();
}

bool PythonCall::KeyEq::operator()(const PythonCall* node, const Key& key)
    const {
  return (*this)(key, node);
}

Partitioning Window::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

Window::Window(Key key)
    : Node(
          NodeType::kWindow,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return windowPhysical(key.input, key.partitionKeys); },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      functions_(std::move(key.functions)),
      partitionKeys_(std::move(key.partitionKeys)),
      orderKeys_(std::move(key.orderKeys)),
      orderTypes_(std::move(key.orderTypes)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!functions_.empty(), "Window must have at least one function");
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      input_->outputColumns().size() + functions_.size());
  VELOX_CHECK_EQ(orderKeys_.size(), orderTypes_.size());
  checkColumns(partitionKeys_, "Window partition key");
  checkColumns(orderKeys_, "Window order key");
  for (const auto& function : functions_) {
    for (ExprCP arg : function.call->as<Call>()->args()) {
      VELOX_CHECK(
          arg->isColumn() || arg->is(PlanType::kLiteralExpr),
          "Window function argument must be a column or a literal: {}",
          arg->toString());
    }
  }
  checkDistinctKeys(partitionKeys_, orderKeys_, "Window");
  for (const auto& function : functions_) {
    // A ROWS bound is an offset in rows, which Velox reads as a constant.
    if (function.frame.type != logical_plan::WindowExpr::WindowType::kRange) {
      continue;
    }
    // A RANGE offset bound is compared against the one ORDER BY key.
    if (function.frame.startValue != nullptr ||
        function.frame.endValue != nullptr) {
      VELOX_CHECK_EQ(
          orderKeys_.size(),
          1,
          "Window RANGE frame with an offset bound requires exactly one order key");
    }
    for (ExprCP bound : {function.frame.startValue, function.frame.endValue}) {
      if (bound != nullptr) {
        checkColumns({bound}, "Window RANGE frame bound");
      }
    }
  }
}

size_t Window::KeyHash::operator()(const Window* node) const {
  size_t hash = hashOf(
      node->input(),
      node->partitionKeys(),
      node->orderKeys(),
      node->orderTypes(),
      node->outputColumns());
  for (const auto& function : node->functions()) {
    hash = velox::bits::hashMix(
        hash, hashOf(function.call, function.frame, function.ignoreNulls));
  }
  return hash;
}

size_t Window::KeyHash::operator()(const Key& key) const {
  size_t hash = hashOf(
      key.input,
      key.partitionKeys,
      key.orderKeys,
      key.orderTypes,
      key.outputColumns);
  for (const auto& function : key.functions) {
    hash = velox::bits::hashMix(
        hash, hashOf(function.call, function.frame, function.ignoreNulls));
  }
  return hash;
}

bool Window::KeyEq::operator()(const Window* left, const Window* right) const {
  return left->input() == right->input() &&
      left->functions() == right->functions() &&
      left->partitionKeys() == right->partitionKeys() &&
      left->orderKeys() == right->orderKeys() &&
      left->orderTypes() == right->orderTypes() &&
      left->outputColumns() == right->outputColumns();
}

bool Window::KeyEq::operator()(const Key& key, const Window* node) const {
  return key.input == node->input() && key.functions == node->functions() &&
      key.partitionKeys == node->partitionKeys() &&
      key.orderKeys == node->orderKeys() &&
      key.orderTypes == node->orderTypes() &&
      key.outputColumns == node->outputColumns();
}

bool Window::KeyEq::operator()(const Window* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning RowNumber::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

RowNumber::RowNumber(Key key)
    : Node(
          NodeType::kRowNumber,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return rankedPhysical(key.input, key.partitionKeys); },
              [&] {
                return key.limit.has_value() ? subsetRelational(key.input)
                                             : sameRowsRelational(key.input);
              })),
      input_(key.input),
      partitionKeys_(std::move(key.partitionKeys)),
      limit_(key.limit),
      rankColumn_(key.rankColumn) {
  VELOX_CHECK_NOT_NULL(input_);
  if (limit_.has_value()) {
    VELOX_CHECK_GT(limit_.value(), 0, "RowNumber limit must be positive");
  }
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      input_->outputColumns().size() + (rankColumn_ != nullptr ? 1 : 0));
  checkColumns(partitionKeys_, "RowNumber partition key");
  checkDistinctKeys(partitionKeys_, /*orderKeys=*/{}, "RowNumber");
}

size_t RowNumber::KeyHash::operator()(const RowNumber* node) const {
  return hashOf(
      node->input(),
      node->partitionKeys(),
      node->limit(),
      node->rankColumn(),
      node->outputColumns());
}

size_t RowNumber::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      key.partitionKeys,
      key.limit,
      key.rankColumn,
      key.outputColumns);
}

bool RowNumber::KeyEq::operator()(const RowNumber* left, const RowNumber* right)
    const {
  return left->input() == right->input() &&
      left->partitionKeys() == right->partitionKeys() &&
      left->limit() == right->limit() &&
      left->rankColumn() == right->rankColumn() &&
      left->outputColumns() == right->outputColumns();
}

bool RowNumber::KeyEq::operator()(const Key& key, const RowNumber* node) const {
  return key.input == node->input() &&
      key.partitionKeys == node->partitionKeys() &&
      key.limit == node->limit() && key.rankColumn == node->rankColumn() &&
      key.outputColumns == node->outputColumns();
}

bool RowNumber::KeyEq::operator()(const RowNumber* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning TopNRowNumber::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

TopNRowNumber::TopNRowNumber(Key key)
    : Node(
          NodeType::kTopNRowNumber,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] { return rankedPhysical(key.input, key.partitionKeys); },
              [&] { return subsetRelational(key.input); })),
      input_(key.input),
      rankFunction_(key.rankFunction),
      partitionKeys_(std::move(key.partitionKeys)),
      orderKeys_(std::move(key.orderKeys)),
      orderTypes_(std::move(key.orderTypes)),
      limit_(key.limit),
      rankColumn_(key.rankColumn),
      partial_(key.partial) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(!orderKeys_.empty(), "TopNRowNumber must have order keys");
  VELOX_CHECK(
      !partial_ || rankColumn_ == nullptr,
      "A partial TopNRowNumber must not have a rank column");
  checkColumns(partitionKeys_, "TopNRowNumber partition key");
  checkColumns(orderKeys_, "TopNRowNumber order key");
  checkDistinctKeys(partitionKeys_, orderKeys_, "TopNRowNumber");
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      input_->outputColumns().size() + (rankColumn_ != nullptr ? 1 : 0));
  VELOX_CHECK_EQ(orderKeys_.size(), orderTypes_.size());
  VELOX_CHECK_GT(limit_, 0);
  VELOX_CHECK_EQ(
      this->outputColumns().size(),
      input_->outputColumns().size() + (rankColumn_ != nullptr ? 1 : 0));
}

size_t TopNRowNumber::KeyHash::operator()(const TopNRowNumber* node) const {
  return hashOf(
      node->input(),
      static_cast<int>(node->rankFunction()),
      node->partitionKeys(),
      node->orderKeys(),
      node->orderTypes(),
      node->limit(),
      node->rankColumn(),
      node->outputColumns(),
      node->partial());
}

size_t TopNRowNumber::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      static_cast<int>(key.rankFunction),
      key.partitionKeys,
      key.orderKeys,
      key.orderTypes,
      key.limit,
      key.rankColumn,
      key.outputColumns,
      key.partial);
}

bool TopNRowNumber::KeyEq::operator()(
    const TopNRowNumber* left,
    const TopNRowNumber* right) const {
  return left->input() == right->input() &&
      left->rankFunction() == right->rankFunction() &&
      left->partitionKeys() == right->partitionKeys() &&
      left->orderKeys() == right->orderKeys() &&
      left->orderTypes() == right->orderTypes() &&
      left->limit() == right->limit() &&
      left->rankColumn() == right->rankColumn() &&
      left->outputColumns() == right->outputColumns() &&
      left->partial() == right->partial();
}

bool TopNRowNumber::KeyEq::operator()(const Key& key, const TopNRowNumber* node)
    const {
  return key.input == node->input() &&
      key.rankFunction == node->rankFunction() &&
      key.partitionKeys == node->partitionKeys() &&
      key.orderKeys == node->orderKeys() &&
      key.orderTypes == node->orderTypes() && key.limit == node->limit() &&
      key.rankColumn == node->rankColumn() &&
      key.outputColumns == node->outputColumns() &&
      key.partial == node->partial();
}

bool TopNRowNumber::KeyEq::operator()(const TopNRowNumber* node, const Key& key)
    const {
  return (*this)(key, node);
}

Partitioning Apply::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return {};
}

Apply::Apply(Key key)
    : Node(
          NodeType::kApply,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input, key.body},
              [] { return PhysicalProperties{}; },
              [] { return RelationalProperties{}; })),
      inputs_{key.input, key.body},
      correlationColumns_(std::move(key.correlationColumns)),
      kind_(key.kind),
      filter_(std::move(key.filter)),
      enforceSingleRow_(key.enforceSingleRow),
      markColumn_(key.markColumn),
      inLhs_(key.inLhs),
      inBodyKey_(key.inBodyKey),
      includeMarker_(key.includeMarker),
      sourceColumns_(key.effectiveSourceColumns()) {
  VELOX_CHECK_NOT_NULL(inputs_[0]);
  VELOX_CHECK_NOT_NULL(inputs_[1]);
  VELOX_CHECK_EQ(sourceColumns_.size(), outputColumns().size());

  // Allowed kinds at Apply: correlated scalar / LEFT lateral (kLeft),
  // CROSS/INNER lateral (kInner), and EXISTS/IN (kLeftSemiProject).
  // Uncorrelated scalars are lowered directly to cross-join +
  // EnforceSingleRow at translate time — no Apply. kAnti / kLeftSemiFilter
  // emerge from the post-decorrelate peephole, never at Apply.
  const bool isLeft = kind_ == velox::core::JoinType::kLeft;
  const bool isInner = kind_ == velox::core::JoinType::kInner;
  VELOX_CHECK(
      isLeft || isInner || kind_ == velox::core::JoinType::kLeftSemiProject,
      "Apply.kind must be kInner / kLeft / kLeftSemiProject; got: {}",
      kind_);

  if (isLeft || isInner) {
    // Scalar / lateral: markColumn and the IN pair are semi/IN-only.
    VELOX_CHECK_NULL(
        markColumn_,
        "markColumn is kLeftSemiProject-only; kLeft/kInner leave it null");
    VELOX_CHECK_NULL(inLhs_, "inLhs is IN-only; non-semi Apply leaves it null");
    VELOX_CHECK_NULL(
        inBodyKey_, "inBodyKey is IN-only; non-semi Apply leaves it null");
    if (isLeft) {
      VELOX_CHECK_NOT_NULL(
          includeMarker_, "kLeft Apply requires an includeMarker");
      // An unmatched input row pads every body column with NULL, so no body
      // column may also be an input column.
      const auto inputColumns =
          PlanObjectSet::fromObjects(inputs_[0]->outputColumns());
      for (ColumnCP column : inputs_[1]->outputColumns()) {
        VELOX_CHECK(
            !inputColumns.contains(column),
            "kLeft Apply body must not output an input column: {}",
            column->toString());
      }
      VELOX_CHECK_EQ(
          includeMarker_->value().type->kind(),
          velox::TypeKind::BOOLEAN,
          "Apply.includeMarker must be BOOLEAN");
    } else {
      // kInner has no NULL-pad rows, so no includeMarker, and (as a
      // table-valued lateral) no cardinality assertion.
      VELOX_CHECK_NULL(
          includeMarker_, "kInner Apply must not have an includeMarker");
      VELOX_CHECK(
          !enforceSingleRow_,
          "kInner Apply must have enforceSingleRow == false");
    }
  } else {
    VELOX_CHECK_NULL(
        includeMarker_, "includeMarker is kLeft-only; kSemi leaves it null");
    VELOX_CHECK_NOT_NULL(
        markColumn_, "kLeftSemiProject Apply requires a markColumn");
    VELOX_CHECK_EQ(
        markColumn_->value().type->kind(),
        velox::TypeKind::BOOLEAN,
        "kLeftSemiProject markColumn must be BOOLEAN");
    VELOX_CHECK(
        !enforceSingleRow_,
        "kLeftSemiProject Apply must have enforceSingleRow == false "
        "(semi/anti has no cardinality assertion)");
  }
  // The IN pair is set together: both null (scalar / EXISTS) or both
  // non-null (IN). Forbid the half-set state.
  VELOX_CHECK_EQ(
      inLhs_ == nullptr,
      inBodyKey_ == nullptr,
      "Apply.inLhs and Apply.inBodyKey must be set together (both null "
      "for scalar / EXISTS; both non-null for IN)");

  // outputColumns shape check, per kind:
  //   kLeft             : input.outputColumns
  //                       ++ unique(body.outputColumns) ++ includeMarker
  //   kLeftSemiProject  : input.outputColumns ++ markColumn
  //
  // A body column that already appears in input.outputColumns by
  // Column* identity occupies a single output slot.
  const auto& inputCols = inputs_[0]->outputColumns();
  VELOX_CHECK_GE(
      outputColumns().size(),
      inputCols.size(),
      "Apply.outputColumns shorter than input.outputColumns");
  for (size_t i = 0; i < inputCols.size(); ++i) {
    VELOX_CHECK(
        outputColumns()[i] == inputCols[i],
        "Apply.outputColumns prefix must match input.outputColumns");
    VELOX_CHECK(
        sourceColumns_[i] == inputCols[i],
        "Apply.sourceColumns prefix must match input.outputColumns");
  }
  if (isLeft || isInner) {
    // kLeft ends with the includeMarker slot; kInner has no marker.
    const size_t markerSlots = isLeft ? 1 : 0;
    VELOX_CHECK_GE(
        outputColumns().size(),
        inputCols.size() + markerSlots,
        "kLeft/kInner Apply.outputColumns shorter than input (+ includeMarker)");
    const size_t bodySlots =
        outputColumns().size() - inputCols.size() - markerSlots;
    VELOX_CHECK_LE(
        bodySlots,
        inputs_[1]->outputColumns().size(),
        "Apply body-col slot count exceeds body's outputColumns");
    PlanObjectSet seen = PlanObjectSet::fromObjects(inputCols);
    PlanObjectSet seenSources = seen;
    ColumnVector bodySources;
    for (ColumnCP source : inputs_[1]->outputColumns()) {
      if (!seenSources.contains(source)) {
        bodySources.push_back(source);
        seenSources.add(source);
      }
    }
    VELOX_CHECK_EQ(
        bodySlots,
        bodySources.size(),
        "Apply body-col slots must cover unique body.outputColumns");
    for (size_t i = 0; i < bodySlots; ++i) {
      ColumnCP column = outputColumns()[inputCols.size() + i];
      VELOX_CHECK(
          !seen.contains(column),
          "Apply.outputColumns body cols must be unique vs input and each other");
      seen.add(column);
      VELOX_CHECK(
          sourceColumns_[inputCols.size() + i] == bodySources[i],
          "Apply.sourceColumns body cols must match body.outputColumns");
      VELOX_CHECK(
          !isLeft || column != bodySources[i],
          "A null-extended Apply output must have a fresh identity: {}",
          column->toString());
    }
    if (isLeft) {
      VELOX_CHECK(
          outputColumns().back() == includeMarker_,
          "Apply.outputColumns must end with includeMarker for kLeft");
      VELOX_CHECK(
          sourceColumns_.back() == includeMarker_,
          "Apply.sourceColumns must end with includeMarker for kLeft");
    }
  } else {
    VELOX_CHECK_EQ(
        outputColumns().size(),
        inputCols.size() + 1,
        "kLeftSemiProject Apply.outputColumns size mismatch");
    VELOX_CHECK(
        outputColumns().back() == markColumn_,
        "Apply.outputColumns must end with markColumn for kLeftSemiProject");
    VELOX_CHECK(
        sourceColumns_.back() == markColumn_,
        "Apply.sourceColumns must end with markColumn for kLeftSemiProject");
  }
}

ColumnCP Apply::outputForSource(ColumnCP source) const {
  const auto it = std::ranges::find(sourceColumns_, source);
  VELOX_CHECK(
      it != sourceColumns_.end(),
      "Apply source column is absent: {}",
      source->toString());
  return outputColumns()[it - sourceColumns_.begin()];
}

size_t Apply::KeyHash::operator()(const Apply* node) const {
  return hashOf(
      node->input(),
      node->body(),
      node->correlationColumns(),
      node->kind(),
      node->filter(),
      node->enforceSingleRow(),
      node->markColumn(),
      node->inLhs(),
      node->inBodyKey(),
      node->includeMarker(),
      node->outputColumns(),
      node->sourceColumns());
}

size_t Apply::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      key.body,
      key.correlationColumns,
      key.kind,
      key.filter,
      key.enforceSingleRow,
      key.markColumn,
      key.inLhs,
      key.inBodyKey,
      key.includeMarker,
      key.outputColumns,
      key.effectiveSourceColumns());
}

bool Apply::KeyEq::operator()(const Apply* left, const Apply* right) const {
  return left->input() == right->input() && left->body() == right->body() &&
      left->correlationColumns() == right->correlationColumns() &&
      left->kind() == right->kind() && left->filter() == right->filter() &&
      left->enforceSingleRow() == right->enforceSingleRow() &&
      left->markColumn() == right->markColumn() &&
      left->inLhs() == right->inLhs() &&
      left->inBodyKey() == right->inBodyKey() &&
      left->includeMarker() == right->includeMarker() &&
      left->outputColumns() == right->outputColumns() &&
      left->sourceColumns() == right->sourceColumns();
}

bool Apply::KeyEq::operator()(const Key& key, const Apply* node) const {
  return key.input == node->input() && key.body == node->body() &&
      key.correlationColumns == node->correlationColumns() &&
      key.kind == node->kind() && key.filter == node->filter() &&
      key.enforceSingleRow == node->enforceSingleRow() &&
      key.markColumn == node->markColumn() && key.inLhs == node->inLhs() &&
      key.inBodyKey == node->inBodyKey() &&
      key.includeMarker == node->includeMarker() &&
      key.outputColumns == node->outputColumns() &&
      key.effectiveSourceColumns() == node->sourceColumns();
}

bool Apply::KeyEq::operator()(const Apply* node, const Key& key) const {
  return (*this)(key, node);
}

namespace {
ColumnVector withIdColumn(const ColumnVector& columns, ColumnCP idColumn) {
  ColumnVector result;
  result.reserve(columns.size() + 1);
  for (ColumnCP column : columns) {
    result.push_back(column);
  }
  result.push_back(idColumn);
  return result;
}
} // namespace

Partitioning AssignUniqueId::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

AssignUniqueId::AssignUniqueId(Key key)
    : Node(
          NodeType::kAssignUniqueId,
          withIdColumn(key.input->outputColumns(), key.idColumn),
          derivedProperties(
              {key.input},
              [&] {
                PhysicalProperties properties{
                    .globalPartition = inheritedPartition(
                        key.input->physicalProperties().globalPartition),
                    .driverPartition = inheritedPartition(
                        key.input->physicalProperties().driverPartition),
                    .driverOrder = groupedDriverOrder(key.idColumn),
                    .globalUnique =
                        key.input->physicalProperties().globalUnique,
                    .driverUnique =
                        key.input->physicalProperties().driverUnique,
                    .globalColocated =
                        key.input->physicalProperties().globalColocated};
                properties.globalUnique.push_back(
                    PlanObjectSet::single(key.idColumn));
                return properties;
              },
              [&] {
                RelationalProperties properties = sameRowsRelational(key.input);
                properties.unique.push_back(
                    PlanObjectSet::single(key.idColumn));
                return properties;
              })),
      input_(key.input),
      idColumn_(key.idColumn) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NOT_NULL(idColumn_);
  VELOX_CHECK_EQ(idColumn_->value().type->kind(), velox::TypeKind::BIGINT);
}

size_t AssignUniqueId::KeyHash::operator()(const AssignUniqueId* node) const {
  return hashOf(node->input(), node->idColumn());
}

size_t AssignUniqueId::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.idColumn);
}

bool AssignUniqueId::KeyEq::operator()(
    const AssignUniqueId* left,
    const AssignUniqueId* right) const {
  return left->input() == right->input() &&
      left->idColumn() == right->idColumn();
}

bool AssignUniqueId::KeyEq::operator()(
    const Key& key,
    const AssignUniqueId* node) const {
  return key.input == node->input() && key.idColumn == node->idColumn();
}

bool AssignUniqueId::KeyEq::operator()(
    const AssignUniqueId* node,
    const Key& key) const {
  return (*this)(key, node);
}

Partitioning EnforceSingleRow::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return projectPartition(
      inputPartitions[0],
      ExprVector{
          input_->outputColumns().begin(), input_->outputColumns().end()},
      outputColumns());
}

EnforceSingleRow::EnforceSingleRow(Key key)
    : Node(
          NodeType::kEnforceSingleRow,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.input},
              [&] {
                const ExprVector inputColumns{
                    key.input->outputColumns().begin(),
                    key.input->outputColumns().end()};
                PhysicalProperties properties{
                    .globalPartition = projectPartition(
                        key.input->physicalProperties().globalPartition,
                        inputColumns,
                        key.outputColumns),
                    .driverPartition = projectPartition(
                        key.input->physicalProperties().driverPartition,
                        inputColumns,
                        key.outputColumns)};
                addUniqueKey(
                    properties,
                    PlanObjectSet{},
                    key.input->physicalProperties(),
                    /*keys=*/{});
                return properties;
              },
              [] { return singleRowRelational(); })),
      input_(key.input) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_EQ(outputColumns().size(), input_->outputColumns().size());
  for (size_t i = 0; i < outputColumns().size(); ++i) {
    VELOX_CHECK(
        outputColumns()[i] != input_->outputColumns()[i],
        "EnforceSingleRow outputs must have fresh identities");
  }
}

size_t EnforceSingleRow::KeyHash::operator()(
    const EnforceSingleRow* node) const {
  return hashOf(node->input(), node->outputColumns());
}

size_t EnforceSingleRow::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.outputColumns);
}

bool EnforceSingleRow::KeyEq::operator()(
    const EnforceSingleRow* left,
    const EnforceSingleRow* right) const {
  return left->input() == right->input() &&
      left->outputColumns() == right->outputColumns();
}

bool EnforceSingleRow::KeyEq::operator()(
    const Key& key,
    const EnforceSingleRow* node) const {
  return key.input == node->input() &&
      key.outputColumns == node->outputColumns();
}

bool EnforceSingleRow::KeyEq::operator()(
    const EnforceSingleRow* node,
    const Key& key) const {
  return (*this)(key, node);
}

namespace {
// The columns of 'keys' when every key is a column.
std::optional<PlanObjectSet> columnSet(const ExprVector& keys) {
  PlanObjectSet columns;
  for (ExprCP key : keys) {
    if (!key->is(PlanType::kColumnExpr)) {
      return std::nullopt;
    }
    columns.add(key);
  }
  return columns;
}

} // namespace

Partitioning EnforceDistinct::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

EnforceDistinct::EnforceDistinct(Key key)
    : Node(
          NodeType::kEnforceDistinct,
          ColumnVector{key.input->outputColumns()},
          derivedProperties(
              {key.input},
              [&] {
                PhysicalProperties properties = passThroughPhysical(key.input);
                if (std::optional<PlanObjectSet> distinctColumns =
                        columnSet(key.distinctKeys)) {
                  addUniqueKey(
                      properties,
                      std::move(*distinctColumns),
                      key.input->physicalProperties(),
                      key.distinctKeys);
                }
                return properties;
              },
              [&] {
                RelationalProperties properties = sameRowsRelational(key.input);
                if (std::optional<PlanObjectSet> distinctColumns =
                        columnSet(key.distinctKeys)) {
                  properties.unique.push_back(std::move(*distinctColumns));
                }
                return properties;
              })),
      input_(key.input),
      distinctKeys_(std::move(key.distinctKeys)),
      errorMessage_(key.errorMessage) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK(
      !distinctKeys_.empty(),
      "EnforceDistinct must have at least one distinct key");
  VELOX_CHECK_NOT_NULL(errorMessage_);
  checkColumns(distinctKeys_, "EnforceDistinct distinct key");
}

size_t EnforceDistinct::KeyHash::operator()(const EnforceDistinct* node) const {
  return hashOf(node->input(), node->distinctKeys(), node->errorMessage());
}

size_t EnforceDistinct::KeyHash::operator()(const Key& key) const {
  return hashOf(key.input, key.distinctKeys, key.errorMessage);
}

bool EnforceDistinct::KeyEq::operator()(
    const EnforceDistinct* left,
    const EnforceDistinct* right) const {
  return left->input() == right->input() &&
      left->distinctKeys() == right->distinctKeys() &&
      left->errorMessage() == right->errorMessage();
}

bool EnforceDistinct::KeyEq::operator()(
    const Key& key,
    const EnforceDistinct* node) const {
  return key.input == node->input() &&
      key.distinctKeys == node->distinctKeys() &&
      key.errorMessage == node->errorMessage();
}

bool EnforceDistinct::KeyEq::operator()(
    const EnforceDistinct* node,
    const Key& key) const {
  return (*this)(key, node);
}

Partitioning Observe::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return inheritedPartition(inputPartitions[0]);
}

Observe::Observe(Key key)
    : Node(
          NodeType::kObserve,
          std::move(key.outputColumns),
          derivedProperties(
              {key.input},
              [&] { return passThroughPhysical(key.input); },
              [&] { return sameRowsRelational(key.input); })),
      input_(key.input),
      name_(key.name),
      aggregates_(std::move(key.aggregates)),
      aggregateColumns_(std::move(key.aggregateColumns)),
      values_(std::move(key.values)),
      valueNames_(std::move(key.valueNames)) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NOT_NULL(name_);
  VELOX_CHECK(!aggregates_.empty(), "Observe must have an aggregate");
  VELOX_CHECK_EQ(aggregates_.size(), aggregateColumns_.size());
  VELOX_CHECK(!values_.empty(), "Observe must have a value");
  VELOX_CHECK_EQ(values_.size(), valueNames_.size());
  for (const auto* aggregate : aggregates_) {
    VELOX_CHECK(
        !aggregate->isDistinct(),
        "Observe aggregate must not be DISTINCT: {}",
        aggregate->toString());
    VELOX_CHECK(
        aggregate->orderKeys().empty(),
        "Observe aggregate must have no ORDER BY: {}",
        aggregate->toString());
  }
  const PlanObjectSet inputColumns =
      PlanObjectSet::fromObjects(input_->outputColumns());
  for (ColumnCP column : outputColumns()) {
    VELOX_CHECK(
        inputColumns.contains(column),
        "Observe output column must be an input column: {}",
        column->toString());
  }
}

Observe::Key Observe::key() const {
  return {
      .input = input_,
      .name = name_,
      .aggregates = aggregates_,
      .aggregateColumns = aggregateColumns_,
      .values = values_,
      .valueNames = valueNames_,
      .outputColumns = outputColumns()};
}

size_t Observe::KeyHash::operator()(const Observe* node) const {
  return (*this)(node->key());
}

size_t Observe::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      key.name,
      key.aggregates,
      key.aggregateColumns,
      key.values,
      key.valueNames,
      key.outputColumns);
}

bool Observe::KeyEq::operator()(const Observe* left, const Observe* right)
    const {
  return (*this)(left->key(), right);
}

bool Observe::KeyEq::operator()(const Key& key, const Observe* node) const {
  return key.input == node->input() && key.name == node->name() &&
      key.aggregates == node->aggregates() &&
      key.aggregateColumns == node->aggregateColumns() &&
      key.values == node->values() && key.valueNames == node->valueNames() &&
      key.outputColumns == node->outputColumns();
}

bool Observe::KeyEq::operator()(const Observe* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning Exchange::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return physicalProperties().globalPartition;
}

Placement Exchange::placementAfter(
    NodeCP input,
    const Partitioning& partitioning,
    bool oneDriverPerTask) {
  const bool global = partitioning.isGlobal();
  VELOX_CHECK(
      global || !oneDriverPerTask,
      "Driver exchange must run in a stage with several drivers per task");
  const bool oneTask = global
      ? partitioning.is(PartitionKind::kGather)
      : input->physicalProperties().globalPartition.is(PartitionKind::kGather);
  const bool oneDriver =
      global ? oneDriverPerTask : partitioning.is(PartitionKind::kGather);
  if (oneTask) {
    return oneDriver ? Placement::kSingleThread : Placement::kSingleTask;
  }
  return oneDriver ? Placement::kOneDriverPerTask : Placement::kDistributed;
}

Exchange::Exchange(Key key)
    : Node(
          NodeType::kExchange,
          ColumnVector{key.input->outputColumns()},
          placedProperties(
              {key.input},
              [&] {
                // An exchange keeps the global unique keys, a broadcast too:
                // each task holds a full copy of the relation. It drops the
                // driver-scoped keys, whose duplicates it may bring together. A
                // global exchange moves rows across tasks, so only a driver
                // exchange keeps the colocated sets.
                const PhysicalProperties& input =
                    key.input->physicalProperties();
                return key.partitioning.isGlobal()
                ? PhysicalProperties{
                      .globalPartition = key.partitioning,
                      .driverPartition = onOneDriverPerTask(key.placement)
                          ? Partitioning::gather(PropertyScope::kDriver)
                          : Partitioning{.scope = PropertyScope::kDriver},
                      .driverOrder = exchangeDriverOrder(key.partitioning),
                      .globalUnique = input.globalUnique}
                : PhysicalProperties{
                      .globalPartition = input.globalPartition.dropOrder(),
                      .driverPartition = key.partitioning,
                      .driverOrder = exchangeDriverOrder(key.partitioning),
                      .globalUnique = input.globalUnique,
                      .globalColocated = input.globalColocated};
              })),
      input_(key.input),
      partitioning_(std::move(key.partitioning)),
      placement_(key.placement) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NE(
      partitioning_.kind,
      PartitionKind::kUnspecified,
      "Exchange requires concrete partitioning");
  // A global exchange's drivers come from its stage, which only its placement
  // records; a driver exchange decides them from its partitioning.
  VELOX_CHECK_EQ(
      placement_,
      placementAfter(
          input_,
          partitioning_,
          partitioning_.isGlobal() && onOneDriverPerTask(placement_)),
      "Exchange placement disagrees with its partitioning");
  const PhysicalProperties& inputProperties = input_->physicalProperties();
  VELOX_CHECK(
      !partitioning_.isGlobal() ||
          !inputProperties.globalPartition.is(PartitionKind::kBroadcast),
      "Global exchange over a broadcast input");
  VELOX_CHECK(
      !partitioning_.is(PartitionKind::kGather) ||
          !(partitioning_.isGlobal() ? inputProperties.globalPartition
                                     : inputProperties.driverPartition)
               .is(PartitionKind::kGather),
      "Gather exchange over an input already gathered at its scope");
  VELOX_CHECK_EQ(
      partitioning_.keys.empty(),
      partitioning_.kind != PartitionKind::kPartitioned,
      "Only a partitioned exchange has partition keys");
  VELOX_CHECK_EQ(
      partitioning_.orderKeys.size(), partitioning_.orderTypes.size());
  VELOX_CHECK(
      partitioning_.orderKeys.empty() ||
          partitioning_.kind == PartitionKind::kGather,
      "Only a gather exchange has merge order");
  VELOX_CHECK(
      partitioning_.partitionType == nullptr ||
          partitioning_.kind == PartitionKind::kPartitioned,
      "Only a partitioned exchange has a partition function");
  VELOX_CHECK(
      !partitioning_.replicateNullsAndAny ||
          (partitioning_.isGlobal() &&
           partitioning_.kind == PartitionKind::kPartitioned),
      "Replicating nulls and any row requires global partitioning");
  VELOX_CHECK(
      partitioning_.isGlobal() ||
          partitioning_.kind == PartitionKind::kPartitioned ||
          partitioning_.kind == PartitionKind::kGather,
      "A driver exchange must partition or gather");

  // A partition or merge-order key must be a column the input produces:
  // whoever places the shuffle materializes an expression key first, so the
  // value is computed once and the consumer above reads that same column.
  checkColumns(partitioning_.keys, "Exchange partitioning key");
  checkColumns(partitioning_.orderKeys, "Exchange merge order key");
}

size_t Exchange::KeyHash::operator()(const Exchange* node) const {
  const auto& partitioning = node->partitioning();
  return hashOf(
      node->input(),
      static_cast<uint8_t>(partitioning.kind),
      partitioning.partitionType,
      partitioning.keys,
      partitioning.orderKeys,
      partitioning.orderTypes,
      static_cast<uint8_t>(partitioning.scope),
      partitioning.replicateNullsAndAny,
      node->placement());
}

size_t Exchange::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      static_cast<uint8_t>(key.partitioning.kind),
      key.partitioning.partitionType,
      key.partitioning.keys,
      key.partitioning.orderKeys,
      key.partitioning.orderTypes,
      static_cast<uint8_t>(key.partitioning.scope),
      key.partitioning.replicateNullsAndAny,
      key.placement);
}

bool Exchange::KeyEq::operator()(const Exchange* left, const Exchange* right)
    const {
  return left->input() == right->input() &&
      left->partitioning() == right->partitioning() &&
      left->placement() == right->placement();
}

bool Exchange::KeyEq::operator()(const Key& key, const Exchange* node) const {
  return key.input == node->input() &&
      key.partitioning == node->partitioning() &&
      key.placement == node->placement();
}

bool Exchange::KeyEq::operator()(const Exchange* node, const Key& key) const {
  return (*this)(key, node);
}

Partitioning TableWrite::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return {};
}

ScanCP FOLLY_NULLABLE
TableWrite::findTargetScan(NodeCP input, BaseTableCP target) {
  if (input->is(NodeType::kScan) && input->as<Scan>()->baseTable() == target) {
    return input->as<Scan>();
  }
  ScanCP found = nullptr;
  for (NodeCP child : input->inputs()) {
    if (ScanCP scan = findTargetScan(child, target)) {
      VELOX_CHECK_NULL(found, "Two scans read a delete's target table");
      found = scan;
    }
  }
  return found;
}

TableWrite::TableWrite(Key key)
    : Node(
          NodeType::kTableWrite,
          ColumnVector{Column::create("rows", Value(toType(velox::BIGINT())))},
          derivedProperties(
              {key.input},
              [] { return PhysicalProperties{}; },
              [] { return RelationalProperties{}; })),
      input_(key.input),
      table_(key.table),
      kind_(key.kind),
      columnExprs_(std::move(key.columnExprs)),
      rowIdColumns_(std::move(key.rowIdColumns)),
      deleteTarget_(key.deleteTarget),
      deleteLayout_(key.deleteLayout) {
  VELOX_CHECK_NOT_NULL(input_);
  VELOX_CHECK_NOT_NULL(table_);
  if (kind_ == connector::WriteKind::kDelete) {
    if (deleteLayout_ == nullptr || !deleteLayout_->hasWriter()) {
      VELOX_CHECK(
          columnExprs_.empty(), "Only a row-level delete writes columns");
    } else {
      const auto& computed = deleteLayout_->computedColumns();
      VELOX_CHECK_EQ(
          columnExprs_.size(),
          rowIdColumns_.size() + computed.size(),
          "A row-level delete writes its row identity and computed columns");
      checkColumns(columnExprs_, "TableWrite column");
      for (size_t i = 0; i < rowIdColumns_.size(); ++i) {
        VELOX_CHECK(
            columnExprs_[i] == rowIdColumns_[i],
            "A row-level delete writes its row identity first");
      }
      for (size_t i = 0; i < computed.size(); ++i) {
        VELOX_CHECK_EQ(
            columnExprs_[rowIdColumns_.size() + i]->as<Column>()->outputName(),
            computed[i].name,
            "A row-level delete writes the computed columns in layout order");
      }
      VELOX_CHECK(
          std::ranges::equal(columnExprs_, input_->outputColumns()),
          "TableWrite input does not produce exactly the written columns");
    }
    VELOX_CHECK_NOT_NULL(deleteTarget_, "A delete has a target table");
    VELOX_CHECK(
        deleteTarget_->schemaTable->connectorTable == table_,
        "DELETE target does not refer to the table being mutated");
    const bool zeroRows = input_->is(NodeType::kValues) &&
        input_->as<Values>()->cardinality() == 0;
    const ScanCP targetScan =
        zeroRows ? nullptr : findTargetScan(input_, deleteTarget_);
    VELOX_CHECK(
        zeroRows || targetScan != nullptr,
        "A delete's input does not read its target table");
    const auto expectedRowIdColumns =
        table_->rowIdColumns(connector::WriteKind::kDelete);
    VELOX_CHECK_EQ(
        rowIdColumns_.size(),
        expectedRowIdColumns.size(),
        "A delete carries the row identity its table names");
    for (size_t i = 0; i < rowIdColumns_.size(); ++i) {
      VELOX_CHECK_EQ(
          rowIdColumns_[i]->schemaName(),
          expectedRowIdColumns[i],
          "A delete carries its table's row identity in order");
      VELOX_CHECK(
          rowIdColumns_[i]->relation() == deleteTarget_,
          "A delete's row identity column does not belong to its target: {}",
          expectedRowIdColumns[i]);
      VELOX_CHECK(
          targetScan == nullptr ||
              std::ranges::find(
                  targetScan->outputColumns(), rowIdColumns_[i]) !=
                  targetScan->outputColumns().end(),
          "A delete's target scan does not produce row identity column: {}",
          expectedRowIdColumns[i]);
      VELOX_CHECK(
          std::ranges::find(input_->outputColumns(), rowIdColumns_[i]) !=
              input_->outputColumns().end(),
          "A delete's input does not produce row identity column: {}",
          expectedRowIdColumns[i]);
    }
  } else {
    VELOX_CHECK_NULL(deleteTarget_, "Only a delete has a target table");
    VELOX_CHECK_NULL(
        deleteLayout_, "Only a delete carries a connector delete layout");
    VELOX_CHECK(
        rowIdColumns_.empty(), "Only a delete identifies the rows it writes");
    VELOX_CHECK(
        !columnExprs_.empty(), "TableWrite must write at least one column");
    VELOX_CHECK_EQ(columnExprs_.size(), table_->type()->size());
    checkColumns(columnExprs_, "TableWrite column");
    // Velox reads the input positionally, so a reordering or widening of the
    // input silently writes the wrong columns.
    VELOX_CHECK(
        std::equal(
            columnExprs_.begin(),
            columnExprs_.end(),
            input_->outputColumns().begin(),
            input_->outputColumns().end()),
        "TableWrite input does not produce exactly the written columns");
  }
}

size_t TableWrite::KeyHash::operator()(const TableWrite* node) const {
  return hashOf(
      node->input(),
      node->table(),
      static_cast<uint8_t>(node->kind()),
      node->columnExprs(),
      node->rowIdColumns(),
      node->deleteTarget(),
      node->deleteLayout());
}

size_t TableWrite::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.input,
      key.table,
      static_cast<uint8_t>(key.kind),
      key.columnExprs,
      key.rowIdColumns,
      key.deleteTarget,
      key.deleteLayout);
}

bool TableWrite::KeyEq::operator()(
    const TableWrite* left,
    const TableWrite* right) const {
  return left->input() == right->input() && left->table() == right->table() &&
      left->kind() == right->kind() &&
      left->columnExprs() == right->columnExprs() &&
      left->rowIdColumns() == right->rowIdColumns() &&
      left->deleteTarget() == right->deleteTarget() &&
      left->deleteLayout() == right->deleteLayout();
}

bool TableWrite::KeyEq::operator()(const Key& key, const TableWrite* node)
    const {
  return key.input == node->input() && key.table == node->table() &&
      key.kind == node->kind() && key.columnExprs == node->columnExprs() &&
      key.rowIdColumns == node->rowIdColumns() &&
      key.deleteTarget == node->deleteTarget() &&
      key.deleteLayout == node->deleteLayout();
}

bool TableWrite::KeyEq::operator()(const TableWrite* node, const Key& key)
    const {
  return (*this)(key, node);
}

namespace {

// Returns the columns of 'branchColumns' at the positions 'columns' have in
// 'outputColumns': state columns as a branch whose columns line up with the
// state's presents them.
ColumnVector alignedColumns(
    const ColumnVector& columns,
    const ColumnVector& outputColumns,
    const ColumnVector& branchColumns) {
  ColumnVector result;
  result.reserve(columns.size());
  for (ColumnCP column : columns) {
    const auto it = std::ranges::find(outputColumns, column);
    VELOX_CHECK(it != outputColumns.end());
    result.push_back(branchColumns[it - outputColumns.begin()]);
  }
  return result;
}

// Returns 'partitioning', whose keys are among 'stateColumns', over the read's
// 'outputColumns' at the same positions.
Partitioning readPartitioning(
    const Partitioning& partitioning,
    const ColumnVector& stateColumns,
    const ColumnVector& outputColumns) {
  ColumnVector keys;
  keys.reserve(partitioning.keys.size());
  for (ExprCP key : partitioning.keys) {
    VELOX_CHECK(
        key->is(PlanType::kColumnExpr),
        "A read's partition keys must be among the columns it reads: {}",
        key->toString());
    keys.push_back(key->as<Column>());
  }
  Partitioning result = partitioning;
  result.keys = toExprs(alignedColumns(keys, stateColumns, outputColumns));
  return result;
}

// Checks that the read presents state columns under fresh ones, then returns
// where it is placed: the state's partitioning over the read's columns, or
// unspecified when the read does not present the partition keys.
Partitioning readPartitioning(const WorkingTable::Key& key) {
  VELOX_CHECK_EQ(
      key.outputColumns.size(),
      key.presentedColumns.size(),
      "WorkingTable must present each of its presented columns once");
  PlanObjectSet presented;
  for (size_t i = 0; i < key.outputColumns.size(); ++i) {
    ColumnCP stateColumn = key.presentedColumns[i];
    VELOX_CHECK(
        std::ranges::find(key.stateColumns, stateColumn) !=
            key.stateColumns.end(),
        "WorkingTable presented column must be a state column: {}",
        stateColumn->toString());
    VELOX_CHECK(
        !presented.contains(stateColumn),
        "WorkingTable must present a state column once: {}",
        stateColumn->toString());
    presented.add(stateColumn);
    VELOX_CHECK(
        key.outputColumns[i] != stateColumn,
        "WorkingTable output column must be fresh: {}",
        key.outputColumns[i]->toString());
    VELOX_CHECK(
        key.outputColumns[i]->value().type->equivalent(
            *stateColumn->value().type),
        "WorkingTable output column type must match its state column: {}",
        key.outputColumns[i]->toString());
  }
  if (!std::ranges::all_of(key.partitioning.keys, [&](ExprCP partitionKey) {
        return presented.contains(partitionKey);
      })) {
    return Partitioning::unspecified(key.partitioning.scope);
  }
  return readPartitioning(
      key.partitioning, key.presentedColumns, key.outputColumns);
}

// The read is unique on the columns it presents for the state's key, when it
// presents them all.
RelationalProperties readRelational(const WorkingTable::Key& key) {
  for (ColumnCP column : key.keyColumns) {
    VELOX_CHECK(
        std::ranges::find(key.stateColumns, column) != key.stateColumns.end(),
        "WorkingTable key column must be a state column: {}",
        column->toString());
  }
  const auto presented = PlanObjectSet::fromObjects(key.presentedColumns);
  if (key.keyColumns.empty() ||
      !std::ranges::all_of(key.keyColumns, [&](ColumnCP column) {
        return presented.contains(column);
      })) {
    return {};
  }
  return {
      .unique = {PlanObjectSet::fromObjects(alignedColumns(
          key.keyColumns, key.presentedColumns, key.outputColumns))}};
}

} // namespace

Partitioning WorkingTable::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return physicalProperties().globalPartition;
}

WorkingTable::WorkingTable(const Key& key)
    : Node(
          NodeType::kWorkingTable,
          ColumnVector{key.outputColumns},
          leafProperties(
              key.placement,
              [&] {
                return PhysicalProperties{
                    .globalPartition = readPartitioning(key)};
              },
              readRelational(key))),
      name_(key.name),
      stateColumns_(key.stateColumns),
      presentedColumns_(key.presentedColumns),
      keyColumns_(key.keyColumns),
      readMode_(key.readMode),
      partitioning_(key.partitioning),
      placement_(key.placement) {
  VELOX_CHECK_NOT_NULL(name_);
  VELOX_CHECK(
      placement_ == Placement::kUnplaced || onOneTask(placement_) ||
          !partitioning_.is(PartitionKind::kGather),
      "Read of gathered state must run on one task");
}

WorkingTable::Key WorkingTable::key() const {
  return {
      .name = name_,
      .stateColumns = stateColumns_,
      .presentedColumns = presentedColumns_,
      .keyColumns = keyColumns_,
      .outputColumns = outputColumns(),
      .readMode = readMode_,
      .partitioning = partitioning_,
      .placement = placement_,
  };
}

RequiredStates WorkingTable::deriveRequiredStates() const {
  return {
      {name_,
       {.columns = stateColumns_,
        .partitioning = partitioning_,
        .keyColumns = keyColumns_}}};
}

// static
void WorkingTable::forEachRead(
    NodeCP node,
    Name name,
    folly::FunctionRef<void(const WorkingTable&)> visit) {
  if (!node->requiredStates().contains(name)) {
    return;
  }
  if (node->is(NodeType::kWorkingTable)) {
    visit(*node->as<WorkingTable>());
    return;
  }
  for (NodeCP input : node->inputs()) {
    forEachRead(input, name, visit);
  }
}

size_t WorkingTable::KeyHash::operator()(const WorkingTable* node) const {
  return hashOf(
      node->name(),
      node->stateColumns(),
      node->presentedColumns(),
      node->keyColumns(),
      node->outputColumns(),
      node->readMode(),
      node->partitioning().kind,
      node->partitioning().keys,
      node->placement());
}

size_t WorkingTable::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.name,
      key.stateColumns,
      key.presentedColumns,
      key.keyColumns,
      key.outputColumns,
      key.readMode,
      key.partitioning.kind,
      key.partitioning.keys,
      key.placement);
}

bool WorkingTable::KeyEq::operator()(
    const WorkingTable* left,
    const WorkingTable* right) const {
  return left->name() == right->name() &&
      left->stateColumns() == right->stateColumns() &&
      left->presentedColumns() == right->presentedColumns() &&
      left->keyColumns() == right->keyColumns() &&
      left->outputColumns() == right->outputColumns() &&
      left->readMode() == right->readMode() &&
      left->partitioning() == right->partitioning() &&
      left->placement() == right->placement();
}

bool WorkingTable::KeyEq::operator()(const Key& key, const WorkingTable* node)
    const {
  return key.name == node->name() && key.stateColumns == node->stateColumns() &&
      key.presentedColumns == node->presentedColumns() &&
      key.keyColumns == node->keyColumns() &&
      key.outputColumns == node->outputColumns() &&
      key.readMode == node->readMode() &&
      key.partitioning == node->partitioning() &&
      key.placement == node->placement();
}

bool WorkingTable::KeyEq::operator()(const WorkingTable* node, const Key& key)
    const {
  return (*this)(key, node);
}

namespace {

// Returns where the read is placed, over the columns it presents.
Partitioning readPartitioning(const InvariantTable::Key& key) {
  return readPartitioning(
      key.partitioning, key.outputColumns, key.outputColumns);
}

} // namespace

Partitioning InvariantTable::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return physicalProperties().globalPartition;
}

InvariantTable::InvariantTable(const Key& key)
    : Node(
          NodeType::kInvariantTable,
          ColumnVector{key.outputColumns},
          leafProperties(
              key.placement,
              [&] {
                return PhysicalProperties{
                    .globalPartition = readPartitioning(key)};
              },
              {})),
      name_(key.name),
      partitioning_(key.partitioning),
      placement_(key.placement) {
  VELOX_CHECK_NOT_NULL(name_);
}

// static
Partitioning InvariantTable::claimedPartitioning(
    const Partitioning& placement,
    const ColumnVector& columns) {
  const auto columnSet = PlanObjectSet::fromObjects(columns);
  const bool keysPresented =
      std::ranges::all_of(placement.keys, [&](ExprCP key) {
        return key->is(PlanType::kColumnExpr) && columnSet.contains(key);
      });
  return keysPresented ? placement
                       : Partitioning::unspecified(PropertyScope::kGlobal);
}

RequiredInputs InvariantTable::deriveRequiredInputs() const {
  return {{name_, {.columns = outputColumns(), .partitioning = partitioning_}}};
}

size_t InvariantTable::KeyHash::operator()(const InvariantTable* node) const {
  return hashOf(
      node->name(),
      node->outputColumns(),
      node->partitioning().kind,
      node->partitioning().keys,
      node->placement());
}

size_t InvariantTable::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.name,
      key.outputColumns,
      key.partitioning.kind,
      key.partitioning.keys,
      key.placement);
}

bool InvariantTable::KeyEq::operator()(
    const InvariantTable* left,
    const InvariantTable* right) const {
  return left->name() == right->name() &&
      left->outputColumns() == right->outputColumns() &&
      left->partitioning() == right->partitioning() &&
      left->placement() == right->placement();
}

bool InvariantTable::KeyEq::operator()(
    const Key& key,
    const InvariantTable* node) const {
  return key.name == node->name() &&
      key.outputColumns == node->outputColumns() &&
      key.partitioning == node->partitioning() &&
      key.placement == node->placement();
}

bool InvariantTable::KeyEq::operator()(
    const InvariantTable* node,
    const Key& key) const {
  return (*this)(key, node);
}

// static
bool InvariantHashJoin::findsMatches(
    const Partitioning& probe,
    const ExprVector& probeKeys,
    const Partitioning& build,
    const ColumnVector& buildKeys) {
  // Every task holds every input row, or every probe row; a probe row then
  // finds each match on the one task that holds both.
  if (build.is(PartitionKind::kBroadcast) ||
      probe.is(PartitionKind::kBroadcast)) {
    return true;
  }
  if (build.is(PartitionKind::kGather)) {
    return probe.is(PartitionKind::kGather);
  }
  ExprVector buildKeyExprs;
  appendAll(buildKeyExprs, buildKeys);
  const auto probeSide = JoinPartitioning::from(probe, probeKeys);
  const auto buildSide = JoinPartitioning::from(build, buildKeyExprs);
  return probeSide.has_value() && buildSide.has_value() &&
      probeSide->coPartitionsWith(*buildSide);
}

Partitioning InvariantHashJoin::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& builder) const {
  return Join::outputPartitioning(
      velox::core::JoinType::kInner,
      inputPartitions[0],
      buildPartitioning_,
      probeKeys_,
      toExprs(buildKeys_),
      PlanObjectSet::fromObjects(outputColumns()),
      outputColumns(),
      sourceColumns_,
      builder);
}

InvariantHashJoin::InvariantHashJoin(Key key, Builder& builder)
    : Node(
          NodeType::kInvariantHashJoin,
          ColumnVector{key.outputColumns},
          derivedProperties(
              {key.probe},
              [&] {
                const auto outputColumns =
                    PlanObjectSet::fromObjects(key.outputColumns);
                const auto buildKeys = toExprs(key.buildKeys);
                const auto& probe = key.probe->physicalProperties();
                return PhysicalProperties{
                    .globalPartition = Join::outputPartitioning(
                        velox::core::JoinType::kInner,
                        probe.globalPartition,
                        key.buildPartitioning,
                        key.probeKeys,
                        buildKeys,
                        outputColumns,
                        key.outputColumns,
                        key.sourceColumns,
                        builder),
                    .driverPartition = Join::outputPartitioning(
                        velox::core::JoinType::kInner,
                        probe.driverPartition,
                        Partitioning::unspecified(PropertyScope::kDriver),
                        key.probeKeys,
                        buildKeys,
                        outputColumns,
                        key.outputColumns,
                        key.sourceColumns,
                        builder)};
              },
              [] { return RelationalProperties{}; })),
      probe_(key.probe),
      name_(key.name),
      probeKeys_(std::move(key.probeKeys)),
      buildKeys_(std::move(key.buildKeys)),
      buildColumns_(std::move(key.buildColumns)),
      filter_(std::move(key.filter)),
      sourceColumns_(std::move(key.sourceColumns)),
      buildPartitioning_(std::move(key.buildPartitioning)) {
  VELOX_CHECK_NOT_NULL(probe_);
  VELOX_CHECK_NOT_NULL(name_);
  VELOX_CHECK(!probeKeys_.empty(), "InvariantHashJoin must have keys");
  VELOX_CHECK_EQ(probeKeys_.size(), buildKeys_.size());
  VELOX_CHECK_EQ(sourceColumns_.size(), outputColumns().size());

  const auto probeColumns = PlanObjectSet::fromObjects(probe_->outputColumns());
  const auto buildColumns = PlanObjectSet::fromObjects(buildColumns_);
  PlanObjectSet keys;
  for (size_t i = 0; i < probeKeys_.size(); ++i) {
    VELOX_CHECK(
        probeKeys_[i]->columns().isSubset(probeColumns),
        "InvariantHashJoin probe key must read the probe side: {}",
        probeKeys_[i]->toString());
    VELOX_CHECK(
        buildColumns.contains(buildKeys_[i]),
        "InvariantHashJoin build key must be a column it reads: {}",
        buildKeys_[i]->toString());
    VELOX_CHECK(
        !keys.contains(buildKeys_[i]),
        "InvariantHashJoin build keys must be distinct: {}",
        buildKeys_[i]->toString());
    keys.add(buildKeys_[i]);
  }
  PlanObjectSet available{probeColumns};
  available.unionSet(buildColumns);
  for (ExprCP conjunct : filter_) {
    VELOX_CHECK(
        conjunct->columns().isSubset(available),
        "InvariantHashJoin filter must read only its probe and build columns: {}",
        conjunct->toString());
  }
  for (ColumnCP source : sourceColumns_) {
    VELOX_CHECK(
        available.contains(source),
        "InvariantHashJoin source must be a probe or build column: {}",
        source->toString());
  }
  if (placed()) {
    VELOX_CHECK(
        findsMatches(
            probe_->physicalProperties().globalPartition,
            probeKeys_,
            buildPartitioning_,
            buildKeys_),
        "InvariantHashJoin input must be placed where every probe row finds its matches");
  }
}

RequiredInputs InvariantHashJoin::deriveRequiredInputs() const {
  RequiredInputs uses = Node::deriveRequiredInputs();
  VELOX_CHECK(
      uses.emplace(
              name_,
              StateRead{
                  .columns = buildColumns_, .partitioning = buildPartitioning_})
          .second,
      "A loop input must be used once: {}",
      name_);
  return uses;
}

size_t InvariantHashJoin::KeyHash::operator()(
    const InvariantHashJoin* node) const {
  return hashOf(
      node->probe(),
      node->name(),
      node->probeKeys(),
      node->buildKeys(),
      node->buildColumns(),
      node->filter(),
      node->outputColumns(),
      node->sourceColumns(),
      node->buildPartitioning().kind,
      node->buildPartitioning().keys);
}

size_t InvariantHashJoin::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.probe,
      key.name,
      key.probeKeys,
      key.buildKeys,
      key.buildColumns,
      key.filter,
      key.outputColumns,
      key.sourceColumns,
      key.buildPartitioning.kind,
      key.buildPartitioning.keys);
}

bool InvariantHashJoin::KeyEq::operator()(
    const InvariantHashJoin* left,
    const InvariantHashJoin* right) const {
  return left->probe() == right->probe() && left->name() == right->name() &&
      left->probeKeys() == right->probeKeys() &&
      left->buildKeys() == right->buildKeys() &&
      left->buildColumns() == right->buildColumns() &&
      left->filter() == right->filter() &&
      left->outputColumns() == right->outputColumns() &&
      left->sourceColumns() == right->sourceColumns() &&
      left->buildPartitioning() == right->buildPartitioning();
}

bool InvariantHashJoin::KeyEq::operator()(
    const Key& key,
    const InvariantHashJoin* node) const {
  return key.probe == node->probe() && key.name == node->name() &&
      key.probeKeys == node->probeKeys() &&
      key.buildKeys == node->buildKeys() &&
      key.buildColumns == node->buildColumns() &&
      key.filter == node->filter() &&
      key.outputColumns == node->outputColumns() &&
      key.sourceColumns == node->sourceColumns() &&
      key.buildPartitioning == node->buildPartitioning();
}

bool InvariantHashJoin::KeyEq::operator()(
    const InvariantHashJoin* node,
    const Key& key) const {
  return (*this)(key, node);
}

namespace {

// The branch reads the fixed point's state, presents the columns the fixed
// point outputs, and reads no other state.
// Returns where the state the branch reads lives.
const Partitioning& checkBranchReadsState(
    NodeCP branch,
    Name name,
    const ColumnVector& stateColumns,
    const ColumnVector& keyColumns,
    std::string_view branchName) {
  const auto& states = branch->requiredStates();
  auto it = states.find(name);
  VELOX_CHECK(
      it != states.end(),
      "FixedPoint branch must read its working table: {}",
      branchName);
  VELOX_CHECK(
      it->second.columns == stateColumns,
      "FixedPoint branch WorkingTable state columns must match the fixed-point output by pointer identity: {}",
      branchName);
  VELOX_CHECK(
      it->second.keyColumns == keyColumns,
      "FixedPoint branch WorkingTable key columns must match the fixed point's: {}",
      branchName);
  VELOX_CHECK_EQ(
      states.size(),
      1,
      "FixedPoint branch must read only the state this fixed point binds: {}, {} states",
      branchName,
      states.size());
  return it->second.partitioning;
}

// Returns how many WorkingTable reads of the latest delta of state 'name'
// 'node' holds.
int32_t countDeltaReads(NodeCP node, Name name) {
  int32_t count = 0;
  WorkingTable::forEachRead(node, name, [&](const WorkingTable& read) {
    if (read.readMode() == WorkingTableReadMode::kLatestDelta) {
      ++count;
    }
  });
  return count;
}

// The anchor, the step, and the convergence when set.
NodeVector fixedPointInputs(const FixedPoint::Key& key) {
  NodeVector inputs{key.anchor, key.step};
  if (key.convergence != nullptr) {
    inputs.push_back(key.convergence);
  }
  for (const auto& input : key.invariantInputs) {
    inputs.push_back(input.node);
  }
  return inputs;
}

bool containsFixedPoint(NodeCP node) {
  return node->is(NodeType::kFixedPoint) ||
      std::ranges::any_of(node->inputs(), containsFixedPoint);
}

// The branch's leaves read the state, an input or nothing, and every input it
// uses is one of 'inputs', read for columns the input outputs. A placed use
// relies on the input's placement or on none.
void checkBranchUsesInputs(
    NodeCP branch,
    const QGVector<FixedPoint::InvariantInput>& inputs,
    std::string_view branchName) {
  VELOX_CHECK(
      !branch->hasInlineLeaf(),
      "FixedPoint branch must read loop-invariant rows through its inputs: {}",
      branchName);
  VELOX_CHECK(
      !containsFixedPoint(branch),
      "FixedPoint branch must run a nested loop as an input: {}",
      branchName);
  for (const auto& [name, use] : branch->requiredInputs()) {
    const auto it =
        std::ranges::find(inputs, name, &FixedPoint::InvariantInput::name);
    VELOX_CHECK(
        it != inputs.end(),
        "FixedPoint branch uses an input the loop does not have: {}, {}",
        branchName,
        name);
    const auto columns = PlanObjectSet::fromObjects(it->node->outputColumns());
    for (ColumnCP column : use.columns) {
      VELOX_CHECK(
          columns.contains(column),
          "FixedPoint branch reads a column its input does not output: {}, {}",
          branchName,
          column->toString());
    }
    if (it->node->placed()) {
      VELOX_CHECK(
          use.partitioning.is(PartitionKind::kUnspecified) ||
              use.partitioning ==
                  it->node->physicalProperties().globalPartition,
          "FixedPoint branch relies on a placement its input does not have: {}, {}",
          branchName,
          name);
    }
  }
}

// The loop's output is the anchor's rows and the step's, so it is partitioned
// as their union is.
Partitioning fixedPointPartition(
    const Partitioning& anchor,
    const Partitioning& step,
    const ColumnVector& sourceColumns,
    const ColumnVector& stepColumns,
    const ColumnVector& outputColumns) {
  // A replicated state is emitted on worker 0 only, which claims no placement.
  if (anchor.is(PartitionKind::kBroadcast) &&
      step.is(PartitionKind::kBroadcast)) {
    return {};
  }
  const std::array<Partitioning, 2> legPartitions{anchor, step};
  return unionGlobalPartition(
      legPartitions, {sourceColumns, stepColumns}, outputColumns);
}

// 'branch', whose columns align with the state's, is placed the way 'state'
// says the state is: gathered, hash-partitioned on the aligned keys, or
// replicated on every worker. The next iteration then finds the state where it
// expects it.
void checkPlacedLikeState(
    NodeCP branch,
    const ColumnVector& branchColumns,
    const ColumnVector& stateColumns,
    const Partitioning& state,
    std::string_view branchName) {
  const auto& placement = branch->physicalProperties().globalPartition;
  if (state.is(PartitionKind::kGather)) {
    VELOX_CHECK(
        placement.is(PartitionKind::kGather),
        "FixedPoint branch must be gathered like its state: {}",
        branchName);
  } else if (state.is(PartitionKind::kPartitioned)) {
    ColumnVector keys;
    for (ExprCP key : state.keys) {
      keys.push_back(key->as<Column>());
    }
    VELOX_CHECK(
        placement.sameClassAs(
            Partitioning::hash(
                PropertyScope::kGlobal,
                toExprs(alignedColumns(keys, stateColumns, branchColumns)))),
        "FixedPoint branch must be partitioned like its state: {}",
        branchName);
  } else if (state.is(PartitionKind::kBroadcast)) {
    VELOX_CHECK(
        placement.is(PartitionKind::kBroadcast),
        "FixedPoint branch must be replicated like its state: {}",
        branchName);
  }
}

// The anchor, the step and the fixed point present the same columns by
// position: the anchor's are 'sourceColumns', and the outputs are fresh.
void checkColumns(const FixedPoint::Key& key) {
  VELOX_CHECK_NOT_NULL(key.anchor);
  VELOX_CHECK_NOT_NULL(key.step);
  VELOX_CHECK(
      std::ranges::equal(key.sourceColumns, key.anchor->outputColumns()),
      "FixedPoint source columns must match anchor by pointer identity");
  VELOX_CHECK_EQ(key.sourceColumns.size(), key.outputColumns.size());
  for (size_t i = 0; i < key.outputColumns.size(); ++i) {
    ColumnCP outputColumn = key.outputColumns[i];
    ColumnCP sourceColumn = key.sourceColumns[i];
    VELOX_CHECK(
        outputColumn != sourceColumn,
        "FixedPoint output must have a fresh identity: {}",
        outputColumn->toString());
    VELOX_CHECK(
        outputColumn->value().type->equivalent(*sourceColumn->value().type),
        "FixedPoint output column type must match its source");
  }

  const auto& anchorColumns = key.anchor->outputColumns();
  const auto& stepColumns = key.step->outputColumns();
  VELOX_CHECK_EQ(
      stepColumns.size(),
      anchorColumns.size(),
      "FixedPoint step must produce the same column count as anchor");
  for (size_t i = 0; i < stepColumns.size(); ++i) {
    const auto& stepType = stepColumns[i]->value().type;
    const auto& anchorType = anchorColumns[i]->value().type;
    VELOX_CHECK(
        stepType->equivalent(*anchorType),
        "FixedPoint step output column {} type does not match anchor: step={}, anchor={}",
        i,
        stepType->toString(),
        anchorType->toString());
  }
}

Partitioning fixedPointPartition(const FixedPoint::Key& key) {
  return fixedPointPartition(
      key.anchor->physicalProperties().globalPartition,
      key.step->physicalProperties().globalPartition,
      key.sourceColumns,
      key.step->outputColumns(),
      key.outputColumns);
}

// Checks the columns before deriving the partitioning, which maps them by
// position.
Node::Properties fixedPointProperties(const FixedPoint::Key& key) {
  checkColumns(key);
  if (placedInputs(fixedPointInputs(key))) {
    return PhysicalProperties{.globalPartition = fixedPointPartition(key)};
  }
  return RelationalProperties{};
}

} // namespace

Partitioning FixedPoint::globalPartition(
    std::span<const Partitioning> inputPartitions,
    Builder& /*builder*/) const {
  return fixedPointPartition(
      inputPartitions[0],
      inputPartitions[1],
      sourceColumns_,
      step()->outputColumns(),
      outputColumns());
}

FixedPoint::FixedPoint(const Key& key)
    : Node(
          NodeType::kFixedPoint,
          ColumnVector{key.outputColumns},
          fixedPointProperties(key)),
      inputs_{fixedPointInputs(key)},
      hasConvergence_(key.convergence != nullptr),
      invariantInputs_(key.invariantInputs),
      name_(key.name),
      keyColumns_(key.keyColumns),
      sourceColumns_(key.sourceColumns),
      maxIterations_(key.maxIterations),
      failAtBound_(key.failAtBound),
      mode_(key.mode) {
  VELOX_CHECK_NOT_NULL(name_);
  VELOX_CHECK(
      !outputColumns().empty(), "FixedPoint must have an output column");
  VELOX_CHECK_GE(
      maxIterations_, 1, "FixedPoint maxIterations must be at least one");
  if (mode_ == FixedPointMode::kAppend) {
    VELOX_CHECK(
        keyColumns_.empty(),
        "FixedPoint in append mode must have no key columns");
  }
  for (ColumnCP column : keyColumns_) {
    VELOX_CHECK(
        std::ranges::find(outputColumns(), column) != outputColumns().end(),
        "FixedPoint key column must be an output column: {}",
        column->toString());
  }
  VELOX_CHECK(
      inputs_[0]->requiredStates().empty(),
      "FixedPoint anchor must not read its working table");
  const auto& state = checkBranchReadsState(
      inputs_[1], name_, outputColumns(), keyColumns_, "step");
  if (mode_ == FixedPointMode::kAppend) {
    VELOX_CHECK_EQ(
        countDeltaReads(inputs_[1], name_),
        1,
        "FixedPoint step must read its latest delta through one WorkingTable");
  }
  if (placed()) {
    checkPlacedLikeState(
        inputs_[0], sourceColumns_, outputColumns(), state, "anchor");
    checkPlacedLikeState(
        inputs_[1],
        inputs_[1]->outputColumns(),
        outputColumns(),
        state,
        "step");
  }

  if (convergence() != nullptr) {
    checkBranchReadsState(
        convergence(), name_, outputColumns(), keyColumns_, "convergence");
    if (mode_ == FixedPointMode::kAppend) {
      VELOX_CHECK_EQ(
          countDeltaReads(convergence(), name_),
          1,
          "FixedPoint convergence must read its latest delta through one "
          "WorkingTable");
    }
    VELOX_CHECK(
        convergence()->requiredStates().at(name_) ==
            inputs_[1]->requiredStates().at(name_),
        "FixedPoint convergence must read the state as the step does");
    const auto& verdict = convergence()->outputColumns();
    VELOX_CHECK_EQ(
        verdict.size(), 1, "FixedPoint convergence must output one column");
    VELOX_CHECK(
        verdict[0]->value().type->kind() == velox::TypeKind::BOOLEAN,
        "FixedPoint convergence must output a BOOLEAN");
  }
  VELOX_CHECK(
      convergence() != nullptr || !movesState(inputs_[1]),
      "FixedPoint whose step repartitions the state needs a convergence");

  for (const auto& input : invariantInputs_) {
    VELOX_CHECK_NOT_NULL(input.name);
    VELOX_CHECK_NOT_NULL(input.node);
    VELOX_CHECK_EQ(
        std::ranges::count(invariantInputs_, input.name, &InvariantInput::name),
        1,
        "FixedPoint input names must be distinct: {}",
        input.name);
    VELOX_CHECK(
        input.node->requiredStates().empty() &&
            input.node->requiredInputs().empty(),
        "FixedPoint input must read no state and no input: {}",
        input.name);
  }
  checkBranchUsesInputs(inputs_[1], invariantInputs_, "step");
  if (convergence() != nullptr) {
    checkBranchUsesInputs(convergence(), invariantInputs_, "convergence");
  }
}

namespace {

// Makes subtrees of a loop's step and convergence inputs of the loop (see
// `FixedPoint::withInvariantInputs`).
class InvariantInputHoister : public NodeRewriter<> {
 public:
  InvariantInputHoister(
      Builder& builder,
      Name loopName,
      QGVector<FixedPoint::InvariantInput> inputs)
      : NodeRewriter<>(builder),
        loopName_{loopName},
        inputs_{std::move(inputs)} {}

  using NodeRewriter<>::rewrite;

  NodeCP rewrite(NodeCP node, NoContext& context) override {
    if (node->requiredStates().empty() && hoistable(node)) {
      return hoist(node);
    }
    return NodeRewriter<>::rewrite(node, context);
  }

  // Rewrites 'branch', the step or the convergence of the loop. A placed
  // branch runs on one driver per task when its reads of the state do.
  NodeCP rewriteBranch(NodeCP branch) {
    oneDriverPerTask_ = false;
    WorkingTable::forEachRead(branch, loopName_, [&](const WorkingTable& read) {
      oneDriverPerTask_ = onOneDriverPerTask(read.placement());
    });
    return rewrite(branch);
  }

  // The inputs the rewritten branches use.
  QGVector<FixedPoint::InvariantInput> usedInputs(
      std::initializer_list<NodeCP> branches) const {
    QGVector<FixedPoint::InvariantInput> used;
    for (const auto& input : inputs_) {
      if (std::ranges::any_of(branches, [&](NodeCP branch) {
            return branch != nullptr &&
                branch->requiredInputs().contains(input.name);
          })) {
        used.push_back(input);
      }
    }
    return used;
  }

 protected:
  NodeCP rewriteApply(const Apply* node, NoContext& context) override {
    ++applyDepth_;
    SCOPE_EXIT {
      --applyDepth_;
    };
    return NodeRewriter<>::rewriteApply(node, context);
  }

 private:
  // A placed subtree moves into an input only when it delivers its rows across
  // drivers as the read that replaces it claims: on one driver in a branch
  // that runs one driver per task, spread arbitrarily otherwise.
  bool hoistable(NodeCP node) const {
    if (applyDepth_ > 0 && !node->inputs().empty()) {
      return false;
    }
    if (!node->placed() || oneDriverPerTask_) {
      return true;
    }
    const auto& drivers = node->physicalProperties().driverPartition;
    return drivers.is(PartitionKind::kUnspecified) ||
        drivers.is(PartitionKind::kArbitrary);
  }

  NodeCP hoist(NodeCP node) {
    if (node->is(NodeType::kInvariantTable) ||
        (node->is(NodeType::kValues) &&
         node->as<Values>()->cardinality() == 0)) {
      return node;
    }
    InputReplacer replacer{builder(), *this};
    NodeCP input = replacer.rewrite(node);
    const Name name = queryCtx()->newName(fmt::format("{}_in", loopName_));
    inputs_.push_back({name, input});
    Placement placement{Placement::kUnplaced};
    Partitioning partitioning;
    if (node->placed()) {
      const auto& inputPartition = node->physicalProperties().globalPartition;
      partitioning = InvariantTable::claimedPartitioning(
          inputPartition, node->outputColumns());
      placement = Node::toPlacement(
          inputPartition.is(PartitionKind::kGather), oneDriverPerTask_);
    }
    return builder().make<InvariantTable>(
        {.name = name,
         .outputColumns = node->outputColumns(),
         .partitioning = std::move(partitioning),
         .placement = placement});
  }

  // Replaces each read in a subtree with the input it reads, and drops those
  // inputs from the loop.
  class InputReplacer : public NodeRewriter<> {
   public:
    InputReplacer(Builder& builder, InvariantInputHoister& hoister)
        : NodeRewriter<>(builder), hoister_{hoister} {}

    using NodeRewriter<>::rewrite;

    NodeCP rewrite(NodeCP node, NoContext& context) override {
      if (node->requiredInputs().empty()) {
        return node;
      }
      VELOX_CHECK(
          !node->is(NodeType::kInvariantHashJoin),
          "A hash join of a loop input cannot move into another input");
      if (node->is(NodeType::kInvariantTable)) {
        return hoister_.takeIn(*node->as<InvariantTable>());
      }
      if (node->is(NodeType::kExchange)) {
        const auto* exchange = node->as<Exchange>();
        if (!exchange->partitioning().isDriver() &&
            exchange->input()->is(NodeType::kInvariantTable)) {
          NodeCP input =
              hoister_.takeIn(*exchange->input()->as<InvariantTable>());
          // The exchange replaces an arbitrary exchange that spread the input.
          if (input->is(NodeType::kExchange) &&
              input->as<Exchange>()->partitioning().is(
                  PartitionKind::kArbitrary)) {
            input = input->as<Exchange>()->input();
          }
          return builder().make<Exchange>(
              {input, exchange->partitioning(), exchange->placement()});
        }
      }
      return NodeRewriter<>::rewrite(node, context);
    }

   private:
    InvariantInputHoister& hoister_;
  };

  // Returns the input 'read' reads, and drops it from the loop's inputs.
  NodeCP takeIn(const InvariantTable& read) {
    const auto it = std::ranges::find(
        inputs_, read.name(), &FixedPoint::InvariantInput::name);
    VELOX_CHECK(
        it != inputs_.end(), "Read of a missing input: {}", read.name());
    NodeCP input = it->node;
    inputs_.erase(it);
    return input;
  }

  const Name loopName_;
  QGVector<FixedPoint::InvariantInput> inputs_;
  // The number of `Apply` bodies enclosing the node being rewritten.
  int32_t applyDepth_{0};
  // Whether the branch being rewritten runs on one driver per task.
  bool oneDriverPerTask_{false};
};

} // namespace

// static
FixedPoint::Key FixedPoint::withInvariantInputs(Key key, Builder& builder) {
  InvariantInputHoister hoister{builder, key.name, key.invariantInputs};
  key.step = hoister.rewriteBranch(key.step);
  if (key.convergence != nullptr) {
    key.convergence = hoister.rewriteBranch(key.convergence);
  }
  key.invariantInputs = hoister.usedInputs({key.step, key.convergence});
  return key;
}

FixedPoint::Key FixedPoint::key() const {
  return {
      .anchor = anchor(),
      .step = step(),
      .name = name_,
      .outputColumns = outputColumns(),
      .keyColumns = keyColumns_,
      .sourceColumns = sourceColumns_,
      .maxIterations = maxIterations_,
      .failAtBound = failAtBound_,
      .mode = mode_,
      .convergence = convergence(),
      .invariantInputs = invariantInputs_,
  };
}

NodeCP FixedPoint::invariantInput(Name name) const {
  const auto it =
      std::ranges::find(invariantInputs_, name, &InvariantInput::name);
  VELOX_CHECK(
      it != invariantInputs_.end(), "FixedPoint has no input: {}", name);
  return it->node;
}

RequiredInputs FixedPoint::deriveRequiredInputs() const {
  RequiredInputs uses = Node::deriveRequiredInputs();
  for (const auto& input : invariantInputs_) {
    uses.erase(input.name);
  }
  return uses;
}

bool FixedPoint::deriveHasInlineLeaf() const {
  return anchor()->hasInlineLeaf();
}

bool FixedPoint::replicatesState() const {
  bool replicated = false;
  WorkingTable::forEachRead(step(), name_, [&](const WorkingTable& read) {
    replicated = read.partitioning().is(PartitionKind::kBroadcast);
  });
  return replicated;
}

// static
bool FixedPoint::movesState(NodeCP node) {
  if (node->requiredStates().empty()) {
    return false;
  }
  // An exchange across the drivers of a task moves no rows between workers.
  return (node->is(NodeType::kExchange) &&
          !node->as<Exchange>()->partitioning().isDriver()) ||
      std::ranges::any_of(node->inputs(), movesState);
}

RequiredStates FixedPoint::deriveRequiredStates() const {
  RequiredStates states = Node::deriveRequiredStates();
  states.erase(name_);
  return states;
}

size_t FixedPoint::KeyHash::operator()(const FixedPoint* node) const {
  return hashOf(
      node->anchor(),
      node->step(),
      node->name(),
      node->outputColumns(),
      node->keyColumns(),
      node->sourceColumns(),
      node->maxIterations(),
      node->failAtBound(),
      node->mode(),
      node->convergence(),
      node->invariantInputs().size());
}

size_t FixedPoint::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.anchor,
      key.step,
      key.name,
      key.outputColumns,
      key.keyColumns,
      key.sourceColumns,
      key.maxIterations,
      key.failAtBound,
      key.mode,
      key.convergence,
      key.invariantInputs.size());
}

bool FixedPoint::KeyEq::operator()(
    const FixedPoint* left,
    const FixedPoint* right) const {
  return left->anchor() == right->anchor() && left->step() == right->step() &&
      left->name() == right->name() &&
      left->outputColumns() == right->outputColumns() &&
      left->keyColumns() == right->keyColumns() &&
      left->sourceColumns() == right->sourceColumns() &&
      left->maxIterations() == right->maxIterations() &&
      left->failAtBound() == right->failAtBound() &&
      left->mode() == right->mode() &&
      left->convergence() == right->convergence() &&
      left->invariantInputs() == right->invariantInputs();
}

bool FixedPoint::KeyEq::operator()(const Key& key, const FixedPoint* node)
    const {
  return key.anchor == node->anchor() && key.step == node->step() &&
      key.name == node->name() && key.outputColumns == node->outputColumns() &&
      key.keyColumns == node->keyColumns() &&
      key.sourceColumns == node->sourceColumns() &&
      key.maxIterations == node->maxIterations() &&
      key.failAtBound == node->failAtBound() && key.mode == node->mode() &&
      key.convergence == node->convergence() &&
      key.invariantInputs == node->invariantInputs();
}

bool FixedPoint::KeyEq::operator()(const FixedPoint* node, const Key& key)
    const {
  return (*this)(key, node);
}

namespace {

// The keys read only 'input's columns.
void checkKeysRead(
    const ExprVector& keys,
    NodeCP input,
    std::string_view role) {
  const auto columns = PlanObjectSet::fromObjects(input->outputColumns());
  for (ExprCP key : keys) {
    VELOX_CHECK(
        key->columns().isSubset(columns),
        "Repeat {} must read only its input: {}",
        role,
        key->toString());
  }
}

// Checks that 'distinct's identities, in its hop elements, excluded elements
// and visited output, all have one type: a vertex's identity of 'keys' for
// vertices.
void checkDistinctTypes(
    const Repeat::Distinct& distinct,
    const ExprVector& keys) {
  const auto& identityType = *distinct.identityType(keys);
  const auto isIdentity = [&](const velox::Type& type) {
    return type.equivalent(identityType);
  };
  const auto checkIdentities = [&](const ExprVector& elements,
                                   std::string_view role) {
    for (ExprCP element : elements) {
      VELOX_CHECK(
          isIdentity(*element->value().type),
          "Repeat {} must have the identity type: {}",
          role,
          element->toString());
    }
  };
  checkIdentities(distinct.hopElements, "hop elements");
  checkIdentities(distinct.excluded, "excluded elements");
  if (distinct.visited != nullptr) {
    const auto& type = *distinct.visited->value().type;
    VELOX_CHECK(
        type.kind() == velox::TypeKind::ARRAY && isIdentity(*type.childAt(0)),
        "Repeat visited must be an array of the identity type: {}",
        distinct.visited->toString());
  }
}

NodeVector repeatInputs(const Repeat::Key& key) {
  NodeVector inputs{key.start, key.hop};
  if (key.end != nullptr) {
    inputs.push_back(key.end);
  }
  return inputs;
}

} // namespace

Partitioning Repeat::globalPartition(
    std::span<const Partitioning> /*inputPartitions*/,
    Builder& /*builder*/) const {
  return {};
}

Repeat::Repeat(const Key& key)
    : Node(
          NodeType::kRepeat,
          ColumnVector{key.outputColumns},
          RelationalProperties{}),
      inputs_(repeatInputs(key)),
      startKeys_(key.startKeys),
      hopSourceKeys_(key.hopSourceKeys),
      hopDestinationKeys_(key.hopDestinationKeys),
      endKeys_(key.endKeys),
      minHops_(key.minHops),
      maxHops_(key.maxHops),
      sourceColumns_(key.sourceColumns),
      hopCount_(key.hopCount),
      selection_(key.selection),
      distinct_(key.distinct) {
  VELOX_CHECK_NOT_NULL(start());
  VELOX_CHECK_NOT_NULL(hop());
  VELOX_CHECK(!startKeys_.empty(), "Repeat needs an identity");
  VELOX_CHECK_EQ(startKeys_.size(), hopSourceKeys_.size());
  VELOX_CHECK_EQ(startKeys_.size(), hopDestinationKeys_.size());
  VELOX_CHECK_EQ(startKeys_.size(), endKeys_.size());
  VELOX_CHECK_GE(minHops_, 0, "Repeat minHops must not be negative");
  if (maxHops_.has_value()) {
    VELOX_CHECK_LE(
        minHops_, *maxHops_, "Repeat minHops must not exceed maxHops");
    VELOX_CHECK(
        minHops_ != 1 || *maxHops_ != 1, "Repeat of exactly one hop is a join");
  } else {
    VELOX_CHECK(
        selection_.has_value() || distinct_.has_value(),
        "Repeat without maxHops must have a selection or a distinct");
  }
  if (selection_.has_value()) {
    VELOX_CHECK_GT(
        selection_->count, 0, "Repeat selection count must be positive");
    if (distinct_.has_value()) {
      VELOX_CHECK_EQ(
          selection_->count,
          1,
          "Repeat with a distinct must select one walk or length");
      VELOX_CHECK(!distinct_->closes, "Repeat with a selection must not close");
      VELOX_CHECK_EQ(
          distinct_->hopElements.size(),
          distinct_->kind == Distinct::Kind::kEdges ? 1 : 0,
          "Repeat with a selection and a distinct must cross one edge per hop");
    }
  }
  ColumnCP visited{nullptr};
  if (distinct_.has_value()) {
    checkKeysRead(distinct_->hopElements, hop(), "hop element");
    checkKeysRead(distinct_->excluded, start(), "excluded element");
    VELOX_CHECK(
        distinct_->kind == Distinct::Kind::kVertices ||
            !distinct_->hopElements.empty(),
        "Repeat distinct edges must have hop elements");
    VELOX_CHECK(
        !distinct_->closes || distinct_->kind == Distinct::Kind::kVertices,
        "Repeat closes only a walk of distinct vertices");
    checkDistinctTypes(*distinct_, startKeys_);
    visited = distinct_->visited;
  }
  checkKeysRead(startKeys_, start(), "start key");
  checkKeysRead(hopSourceKeys_, hop(), "hop source key");
  checkKeysRead(hopDestinationKeys_, hop(), "hop destination key");
  checkKeysRead(endKeys_, end() != nullptr ? end() : start(), "end key");

  auto available = PlanObjectSet::fromObjects(start()->outputColumns());
  if (end() != nullptr) {
    available.unionObjects(end()->outputColumns());
  }
  const auto hopColumns = PlanObjectSet::fromObjects(hop()->outputColumns());
  const auto& sources = effectiveSourceColumns();
  VELOX_CHECK_EQ(sources.size(), outputColumns().size());
  for (size_t i = 0; i < sources.size(); ++i) {
    ColumnCP output = outputColumns()[i];
    if (output == hopCount_ || (visited != nullptr && output == visited)) {
      VELOX_CHECK(
          sources[i] == output,
          "Repeat hop count or visited must supply itself: {}",
          output->toString());
      continue;
    }
    if (available.contains(sources[i])) {
      VELOX_CHECK(
          output == sources[i],
          "Repeat output from start or end must keep its identity: {}",
          output->toString());
      continue;
    }
    VELOX_CHECK(
        hopColumns.contains(sources[i]),
        "Repeat output must come from start, end or hop: {}",
        sources[i]->toString());
    VELOX_CHECK(output != sources[i], "Repeat output from hop must be fresh");
    const auto& type = *output->value().type;
    const auto& sourceType = *sources[i]->value().type;
    if (type.kind() == velox::TypeKind::ARRAY &&
        type.childAt(0)->equivalent(sourceType)) {
      continue;
    }
    VELOX_CHECK(
        type.equivalent(sourceType),
        "Repeat output from hop must be its type or an array of it: {}",
        output->toString());
    VELOX_CHECK(
        maxHops_.has_value(),
        "Repeat outputs a hop column's value only for one hop");
    VELOX_CHECK_LE(
        *maxHops_, 1, "Repeat outputs a hop column's value only for one hop");
  }
  if (hopCount_ != nullptr) {
    VELOX_CHECK_EQ(
        hopCount_->value().type->kind(),
        velox::TypeKind::BIGINT,
        "Repeat hop count must be a BIGINT");
  }
  for (ColumnCP self : {hopCount_, visited}) {
    VELOX_CHECK(
        self == nullptr ||
            std::find(outputColumns().begin(), outputColumns().end(), self) !=
                outputColumns().end(),
        "Repeat hop count or visited must be an output: {}",
        self->toString());
  }
}

const ExprVector& Repeat::excluded() const {
  static const ExprVector kNone;
  return distinct_.has_value() ? distinct_->excluded : kNone;
}

Repeat::Key Repeat::key() const {
  return {
      .start = start(),
      .hop = hop(),
      .end = end(),
      .startKeys = startKeys_,
      .hopSourceKeys = hopSourceKeys_,
      .hopDestinationKeys = hopDestinationKeys_,
      .endKeys = endKeys_,
      .minHops = minHops_,
      .maxHops = maxHops_,
      .outputColumns = outputColumns(),
      .sourceColumns = sourceColumns_,
      .hopCount = hopCount_,
      .selection = selection_,
      .distinct = distinct_,
  };
}

TypeCP Repeat::Distinct::identityType(const ExprVector& keys) const {
  return kind == Kind::kEdges ? hopElements.front()->value().type
                              : ExprFactory::compositeType(keys);
}

size_t Repeat::KeyHash::operator()(const Repeat* node) const {
  return hashOf(
      node->start(),
      node->hop(),
      node->end(),
      node->startKeys(),
      node->hopSourceKeys(),
      node->hopDestinationKeys(),
      node->endKeys(),
      node->minHops(),
      node->maxHops(),
      node->outputColumns(),
      node->sourceColumns(),
      node->hopCount(),
      node->selection(),
      node->distinct());
}

size_t Repeat::KeyHash::operator()(const Key& key) const {
  return hashOf(
      key.start,
      key.hop,
      key.end,
      key.startKeys,
      key.hopSourceKeys,
      key.hopDestinationKeys,
      key.endKeys,
      key.minHops,
      key.maxHops,
      key.outputColumns,
      key.sourceColumns,
      key.hopCount,
      key.selection,
      key.distinct);
}

bool Repeat::KeyEq::operator()(const Repeat* left, const Repeat* right) const {
  return left->start() == right->start() && left->hop() == right->hop() &&
      left->end() == right->end() && left->startKeys() == right->startKeys() &&
      left->hopSourceKeys() == right->hopSourceKeys() &&
      left->hopDestinationKeys() == right->hopDestinationKeys() &&
      left->endKeys() == right->endKeys() &&
      left->minHops() == right->minHops() &&
      left->maxHops() == right->maxHops() &&
      left->outputColumns() == right->outputColumns() &&
      left->sourceColumns() == right->sourceColumns() &&
      left->hopCount() == right->hopCount() &&
      left->selection() == right->selection() &&
      left->distinct() == right->distinct();
}

bool Repeat::KeyEq::operator()(const Key& key, const Repeat* node) const {
  return key.start == node->start() && key.hop == node->hop() &&
      key.end == node->end() && key.startKeys == node->startKeys() &&
      key.hopSourceKeys == node->hopSourceKeys() &&
      key.hopDestinationKeys == node->hopDestinationKeys() &&
      key.endKeys == node->endKeys() && key.minHops == node->minHops() &&
      key.maxHops == node->maxHops() &&
      key.outputColumns == node->outputColumns() &&
      key.sourceColumns == node->sourceColumns() &&
      key.hopCount == node->hopCount() && key.selection == node->selection() &&
      key.distinct == node->distinct();
}

bool Repeat::KeyEq::operator()(const Repeat* node, const Key& key) const {
  return (*this)(key, node);
}

#define V2_DEFINE_ACCEPT(NodeT)                                               \
  void NodeT::accept(const NodeVisitor& visitor, NodeVisitorContext& context) \
      const {                                                                 \
    visitor.visit(*this, context);                                            \
  }

V2_DEFINE_ACCEPT(Scan)
V2_DEFINE_ACCEPT(Filter)
V2_DEFINE_ACCEPT(Project)
V2_DEFINE_ACCEPT(Limit)
V2_DEFINE_ACCEPT(Sort)
V2_DEFINE_ACCEPT(TopN)
V2_DEFINE_ACCEPT(Aggregation)
V2_DEFINE_ACCEPT(GroupId)
V2_DEFINE_ACCEPT(MarkDistinct)
V2_DEFINE_ACCEPT(Values)
V2_DEFINE_ACCEPT(Unnest)
V2_DEFINE_ACCEPT(UnionAll)
V2_DEFINE_ACCEPT(Join)
V2_DEFINE_ACCEPT(IndexLookupJoin)
V2_DEFINE_ACCEPT(Window)
V2_DEFINE_ACCEPT(Inference)
V2_DEFINE_ACCEPT(PythonCall)
V2_DEFINE_ACCEPT(RowNumber)
V2_DEFINE_ACCEPT(TopNRowNumber)
V2_DEFINE_ACCEPT(Apply)
V2_DEFINE_ACCEPT(EnforceSingleRow)
V2_DEFINE_ACCEPT(AssignUniqueId)
V2_DEFINE_ACCEPT(EnforceDistinct)
V2_DEFINE_ACCEPT(Observe)
V2_DEFINE_ACCEPT(Exchange)
V2_DEFINE_ACCEPT(TableWrite)
V2_DEFINE_ACCEPT(WorkingTable)
V2_DEFINE_ACCEPT(InvariantTable)
V2_DEFINE_ACCEPT(InvariantHashJoin)
V2_DEFINE_ACCEPT(FixedPoint)
V2_DEFINE_ACCEPT(Repeat)
V2_DEFINE_ACCEPT(VectorSearch)

#undef V2_DEFINE_ACCEPT

void Node::forEachExpression(
    folly::FunctionRef<void(ExprCP, std::optional<size_t>)> visit) const {
  const auto visitAll = [&](const auto& expressions,
                            std::optional<size_t> inputIndex) {
    for (ExprCP expression : expressions) {
      visit(expression, inputIndex);
    }
  };

  // Visits the columns a node copies from its inputs to its output, each with
  // the input it comes from; a column of a looked-up table has none.
  const auto visitSources = [&](const ColumnVector& sources) {
    std::vector<PlanObjectSet> inputColumns;
    for (NodeCP input : inputs()) {
      inputColumns.push_back(
          PlanObjectSet::fromObjects(input->outputColumns()));
    }
    for (ColumnCP column : sources) {
      std::optional<size_t> inputIndex;
      for (size_t i = 0; i < inputColumns.size(); ++i) {
        if (inputColumns[i].contains(column)) {
          inputIndex = i;
          break;
        }
      }
      visit(column, inputIndex);
    }
  };

  const auto visitAggregateCall = [&](const auto* aggregateCall,
                                      std::optional<size_t> inputIndex) {
    visitAll(aggregateCall->args(), inputIndex);
    if (aggregateCall->condition() != nullptr) {
      visit(aggregateCall->condition(), inputIndex);
    }
    visitAll(aggregateCall->orderKeys(), inputIndex);
  };

  switch (nodeType_) {
    case NodeType::kFilter:
      visitAll(as<Filter>()->predicates(), 0);
      break;
    case NodeType::kProject:
      visitAll(as<Project>()->exprs(), 0);
      break;
    case NodeType::kAggregate: {
      const Aggregation* aggregate = as<Aggregation>();
      visitAll(aggregate->groupingKeys(), 0);
      for (const auto* aggregateCall : aggregate->aggregates()) {
        visitAggregateCall(aggregateCall, 0);
      }
      break;
    }
    case NodeType::kSort:
      visitAll(as<Sort>()->orderKeys(), 0);
      break;
    case NodeType::kTopN:
      visitAll(as<TopN>()->orderKeys(), 0);
      break;
    case NodeType::kJoin: {
      const Join* join = as<Join>();
      visitAll(join->leftKeys(), 0);
      visitAll(join->rightKeys(), 1);
      // Evaluated once per pair of rows.
      visitAll(join->filter(), std::nullopt);
      visitSources(join->sourceColumns());
      break;
    }
    case NodeType::kRepeat: {
      // A walk matches its keys once per hop, not once per row.
      const Repeat* repeat = as<Repeat>();
      for (const auto* keys :
           {&repeat->startKeys(),
            &repeat->hopSourceKeys(),
            &repeat->hopDestinationKeys(),
            &repeat->endKeys()}) {
        visitAll(*keys, std::nullopt);
      }
      visitSources(repeat->effectiveSourceColumns());
      break;
    }
    case NodeType::kVectorSearch: {
      const VectorSearch* search = as<VectorSearch>();
      visitAll(search->leftKeys(), 0);
      visitAll(search->rightKeys(), 1);
      const size_t indexInput =
          search->indexSide() == VectorSearch::IndexSide::kBuild ? 1 : 0;
      visit(search->embedding(), 1 - indexInput);
      visit(search->index(), indexInput);
      visitSources(search->sourceColumns());
      break;
    }
    case NodeType::kIndexLookupJoin: {
      const IndexLookupJoin* join = as<IndexLookupJoin>();
      visitAll(join->probeKeys(), 0);
      // Columns of the indexed table.
      visitAll(join->lookupKeys(), std::nullopt);
      visitAll(join->filter(), std::nullopt);
      visitSources(join->sourceColumns());
      break;
    }
    case NodeType::kInvariantHashJoin: {
      const auto* join = as<InvariantHashJoin>();
      visitAll(join->probeKeys(), 0);
      // Columns of the invariant table.
      visitAll(join->buildKeys(), std::nullopt);
      visitAll(join->filter(), std::nullopt);
      visitSources(join->sourceColumns());
      break;
    }
    case NodeType::kApply: {
      const Apply* apply = as<Apply>();
      visitAll(apply->filter(), std::nullopt);
      if (apply->inLhs() != nullptr) {
        visit(apply->inLhs(), std::nullopt);
      }
      if (apply->inBodyKey() != nullptr) {
        visit(apply->inBodyKey(), std::nullopt);
      }
      // correlationColumns: nested-Apply boundary refs (to nested
      // input cols), not refs from the outer caller's perspective.
      // Refs to outer cols inside the nested body reach the caller via
      // input-tree recursion.
      break;
    }
    case NodeType::kEnforceDistinct:
      visitAll(as<EnforceDistinct>()->distinctKeys(), 0);
      break;
    case NodeType::kObserve:
      for (const auto* aggregateCall : as<Observe>()->aggregates()) {
        visitAggregateCall(aggregateCall, 0);
      }
      break;
    case NodeType::kExchange:
      visitAll(as<Exchange>()->partitioning().keys, 0);
      break;
    case NodeType::kInference:
      visitAll(as<Inference>()->call()->as<Call>()->args(), 0);
      break;
    case NodeType::kPythonCall: {
      // An argument that reads an earlier call's result is evaluated in this
      // node, not on its input.
      const auto& calls = as<PythonCall>()->calls();
      PlanObjectSet results;
      for (const auto& call : calls) {
        results.add(call.result);
      }
      for (const auto& call : calls) {
        for (ExprCP arg : call.args) {
          visit(
              arg,
              arg->columns().hasIntersection(results)
                  ? std::nullopt
                  : std::optional<size_t>{0});
        }
      }
      break;
    }
    case NodeType::kWindow: {
      const Window* window = as<Window>();
      visitAll(window->partitionKeys(), 0);
      visitAll(window->orderKeys(), 0);
      for (const auto& windowFunction : window->functions()) {
        visitAll(windowFunction.call->as<Call>()->args(), 0);
        if (windowFunction.frame.startValue != nullptr) {
          visit(windowFunction.frame.startValue, 0);
        }
        if (windowFunction.frame.endValue != nullptr) {
          visit(windowFunction.frame.endValue, 0);
        }
      }
      break;
    }
    case NodeType::kRowNumber:
      visitAll(as<RowNumber>()->partitionKeys(), 0);
      break;
    case NodeType::kTopNRowNumber: {
      const TopNRowNumber* topN = as<TopNRowNumber>();
      visitAll(topN->partitionKeys(), 0);
      visitAll(topN->orderKeys(), 0);
      break;
    }
    case NodeType::kUnnest: {
      const Unnest* unnest = as<Unnest>();
      visitAll(unnest->unnestExpressions(), 0);
      visitAll(unnest->replicatedColumns(), 0);
      break;
    }
    case NodeType::kUnionAll: {
      const UnionAll* unionAll = as<UnionAll>();
      for (size_t i = 0; i < unionAll->legColumns().size(); ++i) {
        visitAll(unionAll->legColumns()[i], i);
      }
      break;
    }
    case NodeType::kGroupId: {
      const GroupId* groupId = as<GroupId>();
      visitAll(groupId->groupingKeys(), 0);
      visitAll(groupId->aggregationInputs(), 0);
      break;
    }
    case NodeType::kMarkDistinct: {
      const MarkDistinct* markDistinct = as<MarkDistinct>();
      visitAll(markDistinct->distinctKeys(), 0);
      visitAll(markDistinct->masks(), 0);
      break;
    }
    case NodeType::kTableWrite:
      visitAll(as<TableWrite>()->columnExprs(), 0);
      break;
    case NodeType::kFixedPoint:
      visitSources(as<FixedPoint>()->sourceColumns());
      break;
    case NodeType::kScan:
    case NodeType::kValues:
    case NodeType::kLimit:
    case NodeType::kEnforceSingleRow:
    case NodeType::kAssignUniqueId:
    case NodeType::kWorkingTable:
    case NodeType::kInvariantTable:
      // No expressions on these nodes.
      break;
  }
}

void Node::checkExpressionInputs() const {
  forEachExpression([&](ExprCP expr, std::optional<size_t> inputIndex) {
    if (!inputIndex.has_value()) {
      return;
    }
    VELOX_CHECK(
        PlanObjectSet::fromObjects(inputs()[*inputIndex]->outputColumns())
            .containsColumns(expr),
        "Input {} does not supply {} in {}",
        *inputIndex,
        expr->toString(),
        toString());
  });
  for (NodeCP input : inputs()) {
    input->checkExpressionInputs();
  }
}

} // namespace facebook::axiom::optimizer

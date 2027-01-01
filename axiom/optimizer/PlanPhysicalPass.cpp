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

#include "axiom/optimizer/PlanPhysicalPass.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <span>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>

#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/CostModel.h"
#include "axiom/optimizer/DPhyp.h"
#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/ExprSimplifier.h"
#include "axiom/optimizer/GroupedRead.h"
#include "axiom/optimizer/HypergraphBuilder.h"
#include "axiom/optimizer/JoinCluster.h"
#include "axiom/optimizer/JoinFanout.h"
#include "axiom/optimizer/JoinHypergraph.h"
#include "axiom/optimizer/JoinInputRewriter.h"
#include "axiom/optimizer/JoinPartitioning.h"
#include "axiom/optimizer/JoinTreeEmitter.h"
#include "axiom/optimizer/NodeRewriter.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "axiom/optimizer/PhysicalJoin.h"
#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/PrecomputeProjections.h"
#include "axiom/optimizer/VeloxExprImporter.h"
#include "velox/core/PlanNode.h"

namespace facebook::axiom::optimizer {

namespace {

// A counting semi join is its own mirror, so a cluster may put either operand
// on the build side. That rests on the shape INTERSECT ALL lowering gives it:
// the keys cover both inputs' columns, so the exchanged orientation emits the
// same values.
void checkCountingSemiJoinExchangeable(const Join* join) {
  VELOX_CHECK(
      PlanObjectSet::fromObjects(join->leftKeys())
          .containsAll(join->left()->outputColumns()),
      "A counting semi join's keys must cover its probe columns: {}",
      join->left()->toString());
  VELOX_CHECK(
      PlanObjectSet::fromObjects(join->rightKeys())
          .containsAll(join->right()->outputColumns()),
      "A counting semi join's keys must cover its build columns: {}",
      join->right()->toString());
}

bool canPlaceAll(const ExprVector& conjuncts) {
  return std::ranges::all_of(conjuncts, JoinHypergraph::canPlace);
}

// Reorder limit: inner / LEFT / RIGHT / FULL equi-joins,
// plus filtering semijoin (kLeftSemiFilter), antijoins (kAnti, kRightAnti),
// mark-preserving semijoin (kLeftSemiProject), and counting semijoin
// (kCountingLeftSemiFilter). A non-deterministic filter must run on the rows
// of the join it is written on, so it keeps the join out. So does an inner
// join filter that the graph cannot place, since it becomes graph conjuncts.
bool isClusterable(const Join* join) {
  using velox::core::JoinType;
  if (join->leftKeys().empty()) {
    return false;
  }
  if (Expr::hasNonDeterministic(join->filter())) {
    return false;
  }
  if (join->isInner() && !canPlaceAll(join->filter())) {
    return false;
  }
  const auto kind = join->joinType();
  if (kind == JoinType::kCountingLeftSemiFilter) {
    checkCountingSemiJoinExchangeable(join);
    return true;
  }
  return kind == JoinType::kInner || kind == JoinType::kLeft ||
      kind == JoinType::kRight || kind == JoinType::kFull ||
      kind == JoinType::kLeftSemiFilter || kind == JoinType::kAnti ||
      kind == JoinType::kRightAnti || kind == JoinType::kLeftSemiProject;
}

// True when a Filter over `node` stands between joins the cluster enumerates
// together. The emitter applies a conjunct at a join, never at a leaf, so a
// predicate taken from a Filter over a single leaf would move up to the first
// join above, away from the scan pushdown placed it on.
// `dissolveCrossJoins` and `opaqueJoins` say which joins the cluster takes in:
// a bare keyless inner join is descended through only when the first is set,
// and a join named by the second always stays a leaf.
bool separatesJoins(
    NodeCP node,
    bool dissolveCrossJoins,
    const folly::F14FastSet<const Join*>& opaqueJoins) {
  if (node->is(NodeType::kFilter)) {
    return separatesJoins(
        node->as<Filter>()->input(), dissolveCrossJoins, opaqueJoins);
  }
  if (node->is(NodeType::kUnnest)) {
    return separatesJoins(
        node->as<Unnest>()->input(), dissolveCrossJoins, opaqueJoins);
  }
  if (!node->is(NodeType::kJoin)) {
    return false;
  }
  const auto* join = node->as<Join>();
  if (isClusterable(join) && !opaqueJoins.contains(join)) {
    return true;
  }
  // A dissolved cross join puts its children in the cluster, so a Filter over
  // one still stands between whatever they contribute.
  return dissolveCrossJoins && join->isInner() && join->leftKeys().empty() &&
      join->filter().empty();
}

// Appends each column argument in 'args' to 'keys' if not already present,
// building a key set as `groupingKeys U aggregate.args()`. Every argument is a
// column argument except a literal, which has the same value in every row, and
// a lambda, which reads no column: `AggregateExpr` rejects lambda captures.
// Before precompute a column argument may be an expression.
ExprVector unionColumnArgs(const ExprVector& keys, const ExprVector& args) {
  ExprVector merged = keys;
  PlanObjectSet seen = PlanObjectSet::fromObjects(keys);
  for (ExprCP arg : args) {
    if (arg->isLiteral() || arg->is(PlanType::kLambdaExpr) ||
        seen.contains(arg)) {
      continue;
    }
    seen.add(arg);
    merged.push_back(arg);
  }
  return merged;
}

// The DISTINCT aggregates of an aggregation grouped by key set: the grouping
// keys with the aggregate's column arguments. Groups the aggregation's own
// expressions, so the choice of plan reads it before precompute and the
// lowering reuses it after: precompute gives each expression one column, so the
// groups hold for the columns too.
struct DistinctKeySets {
  DistinctKeySets(
      const ExprVector& groupingKeys,
      const AggregateCallVector& aggregates);

  // True when Velox dedups every aggregate natively: they share one signature
  // and none is ordered, since Velox cannot sort unique values.
  bool native() const {
    return sharedSignature && !ordered;
  }

  // True when an inner aggregation on the one key set can dedup every
  // aggregate: they share one signature, with a column argument outside the
  // grouping keys.
  bool twoLevel() const {
    return sharedSignature && numKeySets == 1;
  }

  // True when the aggregates have no two-level form and markers can replace
  // every DISTINCT in an aggregation that can then split: each DISTINCT
  // aggregate has a column argument outside the grouping keys, and no
  // aggregate is ordered.
  bool marked() const {
    return !twoLevel() && numKeySets > 0 && !keysOnly && !ordered;
  }

  // Per aggregate, the index of its key set, or -1 when the aggregate is not
  // DISTINCT or its key set is the grouping keys. Key sets are numbered in the
  // order their first aggregate appears.
  std::vector<int32_t> keySetOf;
  // The number of key sets 'keySetOf' refers to.
  int32_t numKeySets{0};
  // True when every aggregate is DISTINCT with no FILTER and all have the same
  // column arguments.
  bool sharedSignature{true};
  // True when an aggregate has an ORDER BY.
  bool ordered{false};
  // True when a DISTINCT aggregate's key set is the grouping keys.
  bool keysOnly{false};
};

DistinctKeySets::DistinctKeySets(
    const ExprVector& groupingKeys,
    const AggregateCallVector& aggregates) {
  const PlanObjectSet groupingKeySet = PlanObjectSet::fromObjects(groupingKeys);
  folly::F14FastMap<PlanObjectSet, int32_t> indices;
  std::optional<PlanObjectSet> commonArgs;
  keySetOf.reserve(aggregates.size());
  for (const auto* aggregate : aggregates) {
    ordered = ordered || !aggregate->orderKeys().empty();
    const PlanObjectSet columnArgs =
        PlanObjectSet::fromObjects(unionColumnArgs({}, aggregate->args()));
    if (!aggregate->isDistinct() || aggregate->condition() != nullptr ||
        (commonArgs.has_value() && columnArgs != *commonArgs)) {
      sharedSignature = false;
    }
    if (!commonArgs.has_value()) {
      commonArgs = columnArgs;
    }
    PlanObjectSet keySet = groupingKeySet;
    keySet.unionSet(columnArgs);
    if (!aggregate->isDistinct()) {
      keySetOf.push_back(-1);
      continue;
    }
    if (keySet == groupingKeySet) {
      keysOnly = true;
      keySetOf.push_back(-1);
      continue;
    }
    keySetOf.push_back(
        indices.try_emplace(std::move(keySet), numKeySets).first->second);
    numKeySets = static_cast<int32_t>(indices.size());
  }
}

// One MarkDistinct group: all distinct aggregates whose key set
// `(groupingKeys U args)` equals 'keys'. Within a group, each unique FILTER
// condition gets its own per-mask marker; aggregates with no FILTER share
// `markers[0]` (the no-mask marker).
struct MarkDistinctGroup {
  ExprVector keys;
  ColumnVector markers;
  ColumnVector masks;
  // Maps each FILTER condition to the marker that records first occurrence
  // among rows where that condition is true. `nullptr` keys the no-mask
  // marker (`markers[0]`).
  folly::F14FastMap<ExprCP, ColumnCP> filterToMarker;
};

struct DistinctExpansion {
  NodeCP input;
  ExprVector groupingKeys;
  AggregateCallVector aggregates;
};

// Rewrites each aggregate call to read columns: Velox takes a field for an
// argument, a FILTER mask and an ORDER BY key, and a MarkDistinct key set is
// built from the args, so they must be columns before the lowering runs.
// 'precompute' supplies one column per distinct expression, so two aggregates
// reading the same one share it.
//
// A kFinal aggregate's args name the partial's intermediate results, not
// expressions over the input, so they are left alone.
AggregateCallVector precomputeAggregateArgs(
    const AggregateCallVector& aggregates,
    AggregateStep step,
    PrecomputeProjections& precompute,
    Builder& builder) {
  if (step == AggregateStep::kFinal) {
    return aggregates;
  }

  AggregateCallVector result;
  result.reserve(aggregates.size());
  for (const auto* aggregate : aggregates) {
    ExprVector args =
        precompute.toColumns(aggregate->args(), /*allowConstant=*/true);
    ExprCP condition = aggregate->condition() != nullptr
        ? precompute.toColumn(aggregate->condition())
        : nullptr;
    ExprVector orderKeys =
        precompute.toColumns(aggregate->orderKeys(), /*allowConstant=*/false);
    result.push_back(builder.rebuildAggregate(
        aggregate,
        std::move(args),
        aggregate->isDistinct(),
        condition,
        std::move(orderKeys)));
  }
  return result;
}

// Walks a cluster's subtree, taking each node into the cluster or ending the
// branch with it as a leaf. `preserved` is false once the walk has entered an
// input a join above does not preserve, where a node that decides which rows
// that join sees cannot move.
class ClusterCollector {
 public:
  // `dissolveCrossJoins` and `opaqueJoins` carry the same meaning they have in
  // `separatesJoins`, and vary independently: the first collection dissolves
  // cross joins with nothing opaque, and the re-collect that stops dissolving
  // them may still have nothing opaque.
  ClusterCollector(
      JoinCluster& cluster,
      bool dissolveCrossJoins,
      const folly::F14FastSet<const Join*>& opaqueJoins)
      : cluster_{cluster},
        dissolveCrossJoins_{dissolveCrossJoins},
        opaqueJoins_{opaqueJoins} {}

  void collect(NodeCP node, bool preserved, bool unnestMovable) {
    switch (node->nodeType()) {
      case NodeType::kJoin:
        if (collectJoin(node->as<Join>(), preserved, unnestMovable)) {
          return;
        }
        break;
      case NodeType::kFilter:
        if (collectFilter(node->as<Filter>(), preserved, unnestMovable)) {
          return;
        }
        break;
      case NodeType::kUnnest:
        collectUnnest(node->as<Unnest>(), preserved, unnestMovable);
        return;
      default:
        break;
    }
    cluster_.leaves.push_back(node);
  }

 private:
  // These return true when they took the node into the cluster.

  bool collectJoin(JoinCP join, bool preserved, bool unnestMovable) {
    if (isClusterable(join) && !opaqueJoins_.contains(join)) {
      cluster_.joins.push_back(join);
      const auto sides = Join::preservedSides(join->joinType());
      bool leftUnnestMovable = sides.left;
      bool rightUnnestMovable = sides.right;
      if (join->joinType() == velox::core::JoinType::kCountingLeftSemiFilter) {
        leftUnnestMovable = false;
        rightUnnestMovable = false;
      }
      collect(
          join->left(),
          preserved && sides.left,
          unnestMovable && leftUnnestMovable);
      collect(
          join->right(),
          preserved && sides.right,
          unnestMovable && rightUnnestMovable);
      return true;
    }
    // A bare keyless inner join (no keys, no filter) is a comma-join cross
    // product. Descend through it so its children join the cluster as
    // separate relations, letting an equi-predicate elsewhere reconnect
    // them (a spurious cross product that the join graph can avoid). A
    // keyless join that carries a filter is a theta or decorrelated-subquery
    // join; leave it an opaque leaf so its semantics are preserved.
    if (dissolveCrossJoins_ && join->isInner() && join->leftKeys().empty() &&
        join->filter().empty()) {
      collect(join->left(), preserved, unnestMovable);
      collect(join->right(), preserved, unnestMovable);
      return true;
    }
    return false;
  }

  bool collectFilter(FilterCP filter, bool preserved, bool unnestMovable) {
    // A Filter emits its input's columns, so descending through it leaves the
    // relations unchanged. Three things keep it a leaf: a predicate the graph
    // cannot place must run where it was written; a Filter inside an input the
    // join above does not preserve decides which rows that join sees, so it
    // cannot move above the join; a Filter separating no joins is already
    // where pushdown put it.
    if (!canPlaceAll(filter->predicates()) || !preserved ||
        !separatesJoins(filter->input(), dissolveCrossJoins_, opaqueJoins_)) {
      return false;
    }
    appendAll(cluster_.filterPredicates, filter->predicates());
    collect(filter->input(), preserved, unnestMovable);
    return true;
  }

  void collectUnnest(UnnestCP unnest, bool preserved, bool unnestMovable) {
    // A column-free input can contain operators that need physical planning.
    // Keep the full subtree inside a leaf of the cluster.
    if (Expr::hasNonDeterministic(unnest->unnestExpressions()) ||
        unnest->input()->outputColumns().empty()) {
      cluster_.leaves.push_back(unnest);
      return;
    }
    collect(unnest->input(), preserved, unnestMovable);
    // Preserve JoinCluster's post-order invariant.
    cluster_.unnests.push_back(unnest);
    if (!unnestMovable) {
      cluster_.unnestBarriers.push_back(unnest);
    }
  }

  JoinCluster& cluster_;
  const bool dissolveCrossJoins_;
  const folly::F14FastSet<const Join*>& opaqueJoins_;
};

// Removes Unnests whose placement is unconstrained from the graph relation
// list. Walk consumers before producers so a constrained consumer constrains
// every Unnest that supplies one of its expressions.
std::vector<UnnestCP> takeFreeUnnests(JoinCluster& cluster) {
  PlanObjectSet constrainedColumns;
  for (JoinCP join : cluster.joins) {
    constrainedColumns.unionColumns(join->leftKeys());
    constrainedColumns.unionColumns(join->rightKeys());
    constrainedColumns.unionColumns(join->filter());
  }
  constrainedColumns.unionColumns(cluster.filterPredicates);

  const folly::F14FastSet<UnnestCP> barriers{
      cluster.unnestBarriers.begin(), cluster.unnestBarriers.end()};
  folly::F14FastSet<UnnestCP> constrained;
  for (auto it = cluster.unnests.rbegin(); it != cluster.unnests.rend(); ++it) {
    UnnestCP unnest = *it;
    if (barriers.contains(unnest) ||
        constrainedColumns.hasIntersection(unnest->generatedColumns())) {
      constrained.insert(unnest);
      constrainedColumns.unionColumns(unnest->unnestExpressions());
    }
  }

  std::vector<UnnestCP> free;
  std::vector<UnnestCP> remaining;
  free.reserve(cluster.unnests.size());
  remaining.reserve(cluster.unnests.size());
  for (UnnestCP unnest : cluster.unnests) {
    if (constrained.contains(unnest)) {
      remaining.push_back(unnest);
    } else {
      free.push_back(unnest);
      cluster.freeUnnestColumns.unionSet(unnest->generatedColumns());
    }
  }
  cluster.unnests = std::move(remaining);
  return free;
}

// Returns the semi projects of 'cluster' whose mark is in 'columns', directly
// or as an outer join's copy of it.
folly::F14FastSet<const Join*> markProducers(
    const JoinCluster& cluster,
    PlanObjectSet columns) {
  const JoinCluster::FreshOutputs freshOutputs{cluster};
  PlanObjectSet sources;
  columns.forEach<Column>([&](ColumnCP column) {
    sources.add(freshOutputs.source(column, [](JoinCP) {}));
  });
  columns.unionSet(sources);
  folly::F14FastSet<const Join*> producers;
  for (JoinCP join : cluster.joins) {
    if (join->isLeftSemiProject() && columns.contains(join->markColumn())) {
      producers.insert(join);
    }
  }
  return producers;
}

// True when the cluster takes in 'predicates', those of the Filter directly
// above its root. The graph must be able to place each. None may read the mark
// of a semi project in the cluster, which would make that join opaque, or a
// column of an Unnest the cluster places above its joins.
bool absorbs(const JoinCluster& cluster, const ExprVector& predicates) {
  if (!canPlaceAll(predicates)) {
    return false;
  }
  const PlanObjectSet columns = PlanObjectSet::columnsOf(predicates);
  return !columns.hasIntersection(cluster.freeUnnestColumns) &&
      markProducers(cluster, columns).empty();
}

struct CollectedJoinCluster {
  // Relations and operators retained in the hypergraph.
  JoinCluster cluster;
  // Deterministic Unnests reconstructed above the emitted join tree.
  std::vector<UnnestCP> freeUnnests;

  // Returns whether every retained relation has a RelationSet bit.
  bool fitsRelationSet() const {
    return cluster.leaves.size() + cluster.unnests.size() <=
        RelationSet::kMaxRelations;
  }
};

// Collects the cluster under 'root'. The cluster takes in the predicates of
// 'filter', the Filter directly above 'root', when it can.
CollectedJoinCluster collectJoinCluster(
    JoinCP root,
    FilterCP filter,
    bool dissolveCrossJoins,
    const folly::F14FastSet<const Join*>& opaqueJoins) {
  JoinCluster cluster;
  cluster.root = root;
  ClusterCollector{cluster, dissolveCrossJoins, opaqueJoins}.collect(
      root, /*preserved=*/true, /*unnestMovable=*/true);
  std::vector<UnnestCP> freeUnnests = takeFreeUnnests(cluster);
  if (filter != nullptr && absorbs(cluster, filter->predicates())) {
    cluster.absorbedPredicates = filter->predicates();
  }
  return {std::move(cluster), std::move(freeUnnests)};
}

// Partitions relations into sets closed under every edge's total eligibility.
// DPhyp enumerates each set independently and emission joins the sets with
// cross products.
std::vector<RelationSet> connectedComponents(const JoinHypergraph& graph) {
  const size_t numRelations = graph.relations().size();
  std::vector<int32_t> parent(numRelations);
  std::iota(parent.begin(), parent.end(), 0);
  auto find = [&](int32_t id) {
    while (parent[id] != id) {
      parent[id] = parent[parent[id]];
      id = parent[id];
    }
    return id;
  };
  for (const auto& edge : graph.edges()) {
    int32_t representative{-1};
    edge.totalEligibility().forEach([&](int32_t id) {
      if (representative < 0) {
        representative = id;
      } else {
        parent[find(id)] = find(representative);
      }
    });
  }

  std::vector<RelationSet> components;
  std::vector<int32_t> rootToComponent(numRelations, -1);
  for (const auto& relation : graph.relations()) {
    const int32_t root = find(relation.id());
    if (rootToComponent[root] < 0) {
      rootToComponent[root] = static_cast<int32_t>(components.size());
      components.emplace_back();
    }
    components[rootToComponent[root]].add(relation.id());
  }
  return components;
}

// One Unnest removed from the hypergraph and reconstructed above its emitted
// join tree. `replicatedColumns` is the schema required immediately below the
// Unnest; `outputColumns` is the schema it must expose to the next step.
struct FreeUnnestStep {
  // Original logical Unnest supplying expressions and generated columns.
  UnnestCP unnest;
  // Columns passed through from the preceding node.
  ColumnVector replicatedColumns;
  // Schema exposed to the next reconstruction step.
  ColumnVector outputColumns;
};

// Schema contract between graph emission and reconstruction of free Unnests.
// `graphOutputColumns` is the exact schema demanded from the join graph.
// `steps` stays in the collector's producer-before-consumer order, so applying
// it from front to back rebuilds dependent Unnests correctly.
struct FreeUnnestPlacement {
  // Schema required from the emitted join graph.
  ColumnVector graphOutputColumns;
  // Unnests to rebuild in producer-before-consumer order.
  std::vector<FreeUnnestStep> steps;
};

FreeUnnestPlacement planFreeUnnests(
    const std::vector<UnnestCP>& unnests,
    const ColumnVector& rootOutputColumns) {
  ColumnVector required = rootOutputColumns;
  PlanObjectSet requiredSet = PlanObjectSet::fromObjects(required);
  std::vector<FreeUnnestStep> steps(unnests.size());

  for (size_t i = unnests.size(); i > 0; --i) {
    UnnestCP unnest = unnests[i - 1];
    const PlanObjectSet produced = unnest->generatedColumns();
    ColumnVector replicated;
    for (ColumnCP column : required) {
      if (!produced.contains(column)) {
        replicated.push_back(column);
      }
    }

    ColumnVector output = replicated;
    for (ColumnCP column : unnest->outputColumns()) {
      if (produced.contains(column) &&
          (requiredSet.contains(column) ||
           column == unnest->ordinalityColumn() ||
           column == unnest->markerColumn())) {
        output.push_back(column);
      }
    }
    steps[i - 1] = {unnest, replicated, std::move(output)};

    required = std::move(replicated);
    requiredSet = PlanObjectSet::fromObjects(required);
    for (ExprCP expression : unnest->unnestExpressions()) {
      expression->columns().forEach<Column>([&](ColumnCP column) {
        if (!requiredSet.contains(column)) {
          requiredSet.add(column);
          required.push_back(column);
        }
      });
    }
  }
  return {std::move(required), std::move(steps)};
}

NodeCP placeFreeUnnests(
    NodeCP input,
    const FreeUnnestPlacement& placement,
    const ColumnVector& rootOutputColumns,
    Builder& builder,
    ExprSimplifier& simplifier) {
  for (const auto& step : placement.steps) {
    input = PhysicalJoin::makeUnnest(
        {input,
         step.unnest->unnestExpressions(),
         step.replicatedColumns,
         step.unnest->unnestColumns(),
         step.unnest->ordinalityColumn(),
         step.unnest->markerColumn(),
         step.outputColumns},
        builder,
        simplifier);
  }
  if (input->outputColumns() != rootOutputColumns) {
    input = builder.make<Project>(
        {input, toExprs(rootOutputColumns), rootOutputColumns});
  }
  return input;
}

// Keeps a join opaque when another join predicate reads a fresh value it
// produces. A Filter predicate remains guarded by the producing outer edge's
// eligibility and can participate in reordering. A semi-project mark has no
// source relation, so any predicate that reads it keeps its producer opaque.
folly::F14FastSet<const Join*> valueProducersReadInCluster(
    const JoinCluster& cluster) {
  PlanObjectSet joinPredicateColumns;
  for (JoinCP join : cluster.joins) {
    auto add = [&](const ExprVector& exprs) {
      for (ExprCP expr : exprs) {
        joinPredicateColumns.unionSet(expr->columns());
      }
    };
    add(join->leftKeys());
    add(join->rightKeys());
    add(join->filter());
  }
  // A predicate the cluster took from a Filter resolves against the same
  // relations, so a mark it reads also keeps its producer opaque.
  PlanObjectSet predicateColumns = joinPredicateColumns;
  for (ExprCP predicate : cluster.filterPredicates) {
    predicateColumns.unionSet(predicate->columns());
  }
  folly::F14FastSet<const Join*> opaqueJoins =
      markProducers(cluster, std::move(predicateColumns));
  for (JoinCP join : cluster.joins) {
    for (size_t i = 0; i < join->outputColumns().size(); ++i) {
      if (join->outputColumns()[i] != join->sourceColumns()[i] &&
          joinPredicateColumns.contains(join->outputColumns()[i])) {
        opaqueJoins.insert(join);
        break;
      }
    }
  }
  return opaqueJoins;
}

// True if some relation appears in an edge's TES but in no edge's left/right
// key endpoints. Such a relation is connected only by correlation (e.g. an
// outer table referenced inside a decorrelated subquery), so DPhyp cannot grow
// a subgraph to include it. Dissolving a cross join that strands such a
// relation produces an unplannable graph.
bool hasEndpointStrandedRelation(const JoinHypergraph& graph) {
  RelationSet endpoints;
  RelationSet tesUnion;
  for (const auto& edge : graph.edges()) {
    endpoints.unionSet(edge.leftEndpoints());
    endpoints.unionSet(edge.rightEndpoints());
    tesUnion.unionSet(edge.totalEligibility());
  }
  tesUnion.except(endpoints);
  return !tesUnion.empty();
}

// What a consumer needs of an input's partitioning.
enum class Alignment {
  // Rows that agree on the keys share a partition. The partitioning may be on
  // any subset of them, in any order. Enough for an aggregation: every group
  // lands whole on one task.
  kCoLocated,

  // Partitioned on exactly these keys, in this order. A join and a write need
  // this: each compares its keys against another side's, so key i of one must
  // be hashed the same as key i of the other, which a subset does not give.
  kExactKeys,
};

// Physical distribution and ordering required by one connector writer.
struct WriterRequirements {
  // Expressions that choose a writer partition.
  ExprVector partitionKeys;
  // Native connector partitioning within one worker.
  std::shared_ptr<const connector::PartitionType> partitionType;
  // Expressions that order rows within each writer.
  ExprVector orderKeys;
  // Direction and null placement corresponding to `orderKeys`.
  OrderTypeVector orderTypes;
};

OrderTypeVector toOrderTypes(std::span<const connector::SortOrder> sortOrders) {
  OrderTypeVector orderTypes;
  orderTypes.reserve(sortOrders.size());
  for (const auto& order : sortOrders) {
    orderTypes.push_back(
        order.isAscending ? (order.isNullsFirst ? OrderType::kAscNullsFirst
                                                : OrderType::kAscNullsLast)
                          : (order.isNullsFirst ? OrderType::kDescNullsFirst
                                                : OrderType::kDescNullsLast));
  }
  return orderTypes;
}

// True when 'partitioning' meets 'alignment' on 'keys'.
bool satisfies(
    const Partitioning& partitioning,
    const ExprVector& keys,
    Alignment alignment) {
  switch (alignment) {
    case Alignment::kCoLocated:
      return partitioning.coLocates(keys);
    case Alignment::kExactKeys:
      return partitioning.isBucketedOn(keys);
  }
  VELOX_UNREACHABLE();
}

// The cluster join planning orders under a join, and the joins it keeps as
// leaves because the cluster reads values they produce.
struct PlannedCluster {
  CollectedJoinCluster collected;
  folly::F14FastSet<const Join*> opaqueJoins;
};

// Returns the cluster join planning orders under 'join', or nullopt when it
// plans 'join' with its inputs in written order. The cluster takes in the
// predicates of 'filter', the Filter directly above 'join', when it can.
std::optional<PlannedCluster>
planCluster(const Join* join, FilterCP filter, bool syntacticJoinOrder) {
  if (syntacticJoinOrder || !isClusterable(join)) {
    return std::nullopt;
  }
  CollectedJoinCluster collected = collectJoinCluster(
      join,
      filter,
      /*dissolveCrossJoins=*/true,
      /*opaqueJoins=*/{});
  if (collected.cluster.joins.empty()) {
    return std::nullopt;
  }
  folly::F14FastSet<const Join*> opaqueJoins =
      valueProducersReadInCluster(collected.cluster);
  if (!opaqueJoins.empty()) {
    collected = collectJoinCluster(
        join,
        filter,
        /*dissolveCrossJoins=*/true,
        opaqueJoins);
  }
  // A RelationSet holds `kMaxRelations` relations, so a larger cluster has no
  // hypergraph to enumerate over. Join planning keeps the join tree and plans
  // what is below it again, so joins come off the top until the rest fits.
  if (!collected.fitsRelationSet()) {
    return std::nullopt;
  }
  return PlannedCluster{std::move(collected), std::move(opaqueJoins)};
}

// Returns every expression an aggregation evaluates over its input rows: the
// grouping keys, and each aggregate's arguments, FILTER and ORDER BY keys.
ExprVector aggregateExpressions(const Aggregation& aggregate) {
  ExprVector expressions = aggregate.groupingKeys();
  for (const auto* call : aggregate.aggregates()) {
    appendAll(expressions, call->args());
    if (call->condition() != nullptr) {
      expressions.push_back(call->condition());
    }
    appendAll(expressions, call->orderKeys());
  }
  return expressions;
}

// True when 'node' is a join, or a Filter or Unnest over one.
bool startsJoins(NodeCP node) {
  while (node->is(NodeType::kFilter) || node->is(NodeType::kUnnest)) {
    node = node->is(NodeType::kFilter) ? node->as<Filter>()->input()
                                       : node->as<Unnest>()->input();
  }
  return node->is(NodeType::kJoin);
}

// True when 'join' outputs each column of 'side' it passes on under the
// column's own identity.
bool passesThrough(const Join& join, NodeCP side) {
  const auto sideColumns = PlanObjectSet::fromObjects(side->outputColumns());
  for (size_t i = 0; i < join.outputColumns().size(); ++i) {
    if (sideColumns.contains(join.sourceColumns()[i]) &&
        join.outputColumns()[i] != join.sourceColumns()[i]) {
      return false;
    }
  }
  return true;
}

// True when the walk over the relations of a join tree enters 'side' of
// 'join': the join preserves the side and outputs its columns unchanged.
bool entersSide(const Join& join, NodeCP side) {
  const Join::Sides preserved = Join::preservedSides(join.joinType());
  const bool preservesSide =
      side == join.left() ? preserved.left : preserved.right;
  return preservesSide && passesThrough(join, side);
}

// Returns true when 'input' has fewer rows than the times an expression that
// reads only its columns is evaluated above it, so computing the expression at
// 'input' costs less. That count is 'evaluations' when known. Otherwise it is
// taken as the rows of the largest of 'others', the relations joined with
// 'input': a many-to-one join yields about one row per row of its largest
// input. An unknown size among 'others' is skipped, which leaves a smaller
// largest. An input with at most one row always qualifies.
bool hasFewerRows(
    NodeCP input,
    std::optional<float> evaluations,
    std::span<const NodeCP> others,
    EstimateProvider& estimateProvider) {
  if (input->atMostOneRow()) {
    return true;
  }
  if (!evaluations.has_value()) {
    for (NodeCP other : others) {
      const std::optional<float> rows =
          estimateProvider.estimate(other).cardinality;
      if (other != input && rows.has_value() &&
          !(evaluations.has_value() && *evaluations >= *rows)) {
        evaluations = rows;
      }
    }
  }
  return lessThan(estimateProvider.estimate(input).maxCardinality, evaluations);
}

// Computes the parts of a consumer's expressions that read a single relation
// of the join tree below the consumer at that relation, when the relation has
// fewer rows than the tree's output, so each part runs once per row of the
// relation.
//
//   SELECT t_k + array_max(a) * 2
//   FROM t, (SELECT array_agg(u_k) AS a FROM u), v
//
//   Project t_k + array_max(a) * 2       Project t_k + m
//     Join                                 Join
//       Join                                 Join
//         Scan t                    ->         Scan t
//         Aggregate a                          Project m := array_max(a) * 2
//       Scan v                                   Aggregate a
//                                            Scan v
//
// The relations are those join planning orders, from `planCluster`: the
// leaves of the cluster it plans for a join, or the inputs of a join it plans
// in written order. A relation that is itself planned as a join, alone or
// under a Filter or Unnest, contributes the relations it is planned with. A
// Project over a relation leaves every join in place, so join planning orders
// the same relations as before. Only relations that every join above
// preserves, and whose columns it passes on unchanged, take parts: their
// columns reach the consumer as they produce them. `JoinInputRewriter` decides
// which parts move, and moves only those that do not widen the data.
class SmallRelationExpressions {
 public:
  // 'syntacticJoinOrder' is what join planning plans with.
  SmallRelationExpressions(
      Builder& builder,
      ExprSimplifier& simplifier,
      EstimateProvider& estimateProvider,
      bool syntacticJoinOrder)
      : builder_{builder},
        simplifier_{simplifier},
        estimateProvider_{estimateProvider},
        syntacticJoinOrder_{syntacticJoinOrder} {}

  // Returns 'input' with the parts of 'exprs' that read only a small relation
  // computed at that relation, and every node above it passing on what the
  // consumer then reads, and sets 'moved' to the column each part became.
  // 'exprs' are what the consumer evaluates over 'input'. Returns 'input'
  // unchanged, with 'moved' empty, when nothing moves.
  NodeCP
  rewrite(NodeCP input, const ExprVector& exprs, PlanSubstitutions& moved) {
    if (!startsJoins(input)) {
      return input;
    }
    std::vector<NodeCP> relations;
    collectRelations(input, relations);
    const std::optional<float> outputRows =
        estimateProvider_.estimate(input).cardinality;
    std::vector<NodeCP> small;
    for (NodeCP relation : relations) {
      if (hasFewerRows(relation, outputRows, relations, estimateProvider_)) {
        small.push_back(relation);
      }
    }
    if (small.empty()) {
      return input;
    }

    // An F14NodeMap keeps each value in place, so the rewriter's pointers into
    // it stay valid.
    Precomputes precomputes;
    std::vector<JoinInputRewriter::Input> inputs;
    for (NodeCP relation : small) {
      auto& precompute =
          precomputes
              .try_emplace(
                  relation,
                  PrecomputeProjections{
                      relation,
                      builder_,
                      simplifier_,
                      /*projectAllInputs=*/false},
                  PlanObjectSet::fromObjects(relation->outputColumns()))
              .first->second;
      inputs.push_back({&precompute.projections, &precompute.columns});
    }
    JoinInputRewriter rewriter{
        std::move(inputs), builder_, /*onlyNarrowing=*/true};
    const ExprVector rewritten = rewriter.rewrite(exprs);
    if (rewriter.moved().empty()) {
      return input;
    }

    PlanObjectSet needed;
    needed.unionColumns(rewritten);
    moved = rewriter.moved();
    return rebuild(input, needed, precomputes, rewriter);
  }

 private:
  // A small relation's projection and the columns the relation outputs.
  struct Precompute {
    PrecomputeProjections projections;
    PlanObjectSet columns;
  };

  using Precomputes = folly::F14NodeMap<NodeCP, Precompute>;

  // Appends to 'relations' the relations join planning plans 'node' with, and
  // adds to 'path_' each node between 'node' and them.
  void collectRelations(NodeCP node, std::vector<NodeCP>& relations) {
    if (!startsJoins(node)) {
      relations.push_back(node);
      return;
    }
    path_.insert(node);
    if (!node->is(NodeType::kJoin)) {
      collectRelations(singleInput(node), relations);
      return;
    }
    const auto* join = node->as<Join>();
    std::optional<PlannedCluster> planned =
        planCluster(join, /*filter=*/nullptr, syntacticJoinOrder_);
    if (!planned.has_value()) {
      for (NodeCP side : {join->left(), join->right()}) {
        if (entersSide(*join, side)) {
          collectRelations(side, relations);
        }
      }
      return;
    }
    const folly::F14FastSet<NodeCP> leaves{
        planned->collected.cluster.leaves.begin(),
        planned->collected.cluster.leaves.end()};
    collectClusterRelations(join, leaves, relations);
  }

  // Walks the part of a cluster below 'node', which every node of the cluster
  // that is not one of its 'leaves' is: a join, a Filter or an Unnest.
  void collectClusterRelations(
      NodeCP node,
      const folly::F14FastSet<NodeCP>& leaves,
      std::vector<NodeCP>& relations) {
    if (leaves.contains(node)) {
      collectRelations(node, relations);
      return;
    }
    path_.insert(node);
    if (node->is(NodeType::kJoin)) {
      const auto* join = node->as<Join>();
      for (NodeCP side : {join->left(), join->right()}) {
        if (entersSide(*join, side)) {
          collectClusterRelations(side, leaves, relations);
        }
      }
      return;
    }
    collectClusterRelations(singleInput(node), leaves, relations);
  }

  // The input of 'node', a Filter or an Unnest.
  static NodeCP singleInput(NodeCP node) {
    if (node->is(NodeType::kFilter)) {
      return node->as<Filter>()->input();
    }
    VELOX_CHECK(node->is(NodeType::kUnnest));
    return node->as<Unnest>()->input();
  }

  // Returns 'node' outputting the columns in 'needed' that it produces, each
  // small relation under it replaced by its projection. A small relation keeps
  // the columns 'needed' reads from it.
  NodeCP rebuild(
      NodeCP node,
      const PlanObjectSet& needed,
      Precomputes& precomputes,
      JoinInputRewriter& rewriter) {
    if (const auto it = precomputes.find(node); it != precomputes.end()) {
      for (ColumnCP column : node->outputColumns()) {
        if (needed.contains(column)) {
          rewriter.keep(column);
        }
      }
      return std::move(it->second.projections).node();
    }
    if (!path_.contains(node)) {
      return node;
    }
    if (node->is(NodeType::kJoin)) {
      return rebuildJoin(node->as<Join>(), needed, precomputes, rewriter);
    }
    if (node->is(NodeType::kFilter)) {
      const auto* filter = node->as<Filter>();
      PlanObjectSet inputNeeded = needed;
      inputNeeded.unionColumns(filter->predicates());
      NodeCP input =
          rebuild(filter->input(), inputNeeded, precomputes, rewriter);
      return builder_.make<Filter>({input, filter->predicates()});
    }
    return rebuildUnnest(node->as<Unnest>(), needed, precomputes, rewriter);
  }

  // Returns 'join' over its sides rebuilt for the columns it reads and the
  // columns in 'needed'. The join keeps its outputs that 'needed' contains and
  // passes through the columns in 'needed' that its sides now produce.
  NodeCP rebuildJoin(
      const Join* join,
      const PlanObjectSet& needed,
      Precomputes& precomputes,
      JoinInputRewriter& rewriter) {
    PlanObjectSet inputNeeded = needed;
    inputNeeded.unionColumns(join->leftKeys());
    inputNeeded.unionColumns(join->rightKeys());
    inputNeeded.unionColumns(join->filter());
    ColumnVector outputColumns;
    ColumnVector sourceColumns;
    const ColumnCP mark =
        Join::projectsMark(join->joinType()) ? join->markColumn() : nullptr;
    for (size_t i = 0; i < join->outputColumns().size(); ++i) {
      if (join->outputColumns()[i] != mark &&
          needed.contains(join->outputColumns()[i])) {
        outputColumns.push_back(join->outputColumns()[i]);
        sourceColumns.push_back(join->sourceColumns()[i]);
        inputNeeded.add(join->sourceColumns()[i]);
      }
    }
    std::array<NodeCP, 2> sides{join->left(), join->right()};
    for (NodeCP& side : sides) {
      side = rebuild(side, inputNeeded, precomputes, rewriter);
    }
    // The parts computed below reach the consumer through this join.
    const auto outputs = PlanObjectSet::fromObjects(outputColumns);
    for (NodeCP side : sides) {
      for (ColumnCP column : side->outputColumns()) {
        if (needed.contains(column) && !outputs.contains(column)) {
          outputColumns.push_back(column);
          sourceColumns.push_back(column);
        }
      }
    }
    if (mark != nullptr) {
      outputColumns.push_back(mark);
      sourceColumns.push_back(mark);
    }
    return builder_.make<Join>({
        .left = sides[0],
        .right = sides[1],
        .joinType = join->joinType(),
        .leftKeys = join->leftKeys(),
        .rightKeys = join->rightKeys(),
        .filter = join->filter(),
        .nullAware = join->nullAware(),
        .nullAsValue = join->nullAsValue(),
        .outputColumns = std::move(outputColumns),
        .sourceColumns = std::move(sourceColumns),
        .keyShipping = join->keyShipping(),
    });
  }

  // Returns 'unnest' over its input rebuilt for the expressions it unnests and
  // the columns in 'needed'. The unnest keeps the columns it produces and the
  // replicated columns that 'needed' contains, and replicates the columns in
  // 'needed' that its input now produces.
  NodeCP rebuildUnnest(
      const Unnest* unnest,
      const PlanObjectSet& needed,
      Precomputes& precomputes,
      JoinInputRewriter& rewriter) {
    PlanObjectSet inputNeeded = needed;
    inputNeeded.unionColumns(unnest->unnestExpressions());
    NodeCP input = rebuild(unnest->input(), inputNeeded, precomputes, rewriter);
    const auto replicated =
        PlanObjectSet::fromObjects(unnest->replicatedColumns());
    ColumnVector replicatedColumns;
    ColumnVector outputColumns;
    for (ColumnCP column : unnest->outputColumns()) {
      if (!replicated.contains(column)) {
        outputColumns.push_back(column);
      } else if (needed.contains(column)) {
        replicatedColumns.push_back(column);
        outputColumns.push_back(column);
      }
    }
    // The parts computed below reach the consumer through this unnest.
    for (ColumnCP column : input->outputColumns()) {
      if (needed.contains(column) && !replicated.contains(column)) {
        replicatedColumns.push_back(column);
        outputColumns.push_back(column);
      }
    }
    return builder_.make<Unnest>({
        .input = input,
        .unnestExpressions = unnest->unnestExpressions(),
        .replicatedColumns = std::move(replicatedColumns),
        .unnestColumns = unnest->unnestColumns(),
        .ordinalityColumn = unnest->ordinalityColumn(),
        .markerColumn = unnest->markerColumn(),
        .outputColumns = std::move(outputColumns),
    });
  }

  Builder& builder_;
  ExprSimplifier& simplifier_;
  EstimateProvider& estimateProvider_;
  const bool syntacticJoinOrder_;
  // The nodes between the consumer's input and the relations, which pass the
  // moved parts on.
  folly::F14FastSet<NodeCP> path_;
};

// What the consumer of a node's output prefers for it.
struct PhysicalContext {
  // Columns of the node's output that the consumer partitions rows on, as a
  // fixed point's step needs its output partitioned on the state's keys, or a
  // GROUP BY on its keys. Empty when it needs nothing. What a node does with
  // the preference:
  // - keeps its input's rows in place: passes it to its input; a projection
  //   maps it through its expressions;
  // - co-locates rows on keys (see 'coLocationKeys'): partitions on the
  //   preferred keys wherever it moves rows, and prefers for its input the
  //   keys it partitions on;
  // - a cluster of joins: picks the plan cheapest once it co-locates rows on
  //   the keys (see 'PlanSet::bestCoLocatedOn').
  ExprVector preferredPartitionKeys;

  // Columns of the node's output on which an aggregation or EnforceDistinct
  // above groups rows. When rows arrive with equal values of all of them
  // contiguous within each driver, it streams; with some of them, it flushes
  // its hash table whenever they change. Empty when nothing above groups. What
  // a node does with the preference:
  // - keeps its input's rows in order: passes it to its input; a projection
  //   maps it through its expressions;
  // - a cluster of joins: picks the plan cheapest with the grouping
  //   included (see 'PlanSet::bestForGrouping').
  ExprVector preferredGroupingKeys;
};

class PhysicalPlanRewriter : public NodeRewriter<PhysicalContext> {
 public:
  // 'oneTask' says whether the plan runs on one task. A fixed point's step
  // plans within a task, so its 'numWorkers' is 1 whatever the plan's task
  // count; its leaves run on 'numDrivers' drivers per task. 'loopInputs' are
  // the placed inputs of the fixed point whose step or convergence this plans,
  // which its reads claim the placement of. 'statePartitioning' says where a
  // fixed point's state lives, which every read of the state in its step
  // carries. 'gatherOntoOneDriver' puts the rows of each gather between workers
  // on one driver: the gather starts the last plan of a fixed point's
  // convergence, which Velox runs on one driver.
  PhysicalPlanRewriter(
      Builder& builder,
      ExprSimplifier& simplifier,
      EstimateProvider& estimateProvider,
      const OptimizerSession& session,
      const OptimizerOptions& options,
      int32_t numWorkers,
      int32_t numDrivers,
      bool oneTask,
      const QGVector<FixedPoint::InvariantInput>* loopInputs = nullptr,
      Partitioning statePartitioning = {},
      bool gatherOntoOneDriver = false)
      : NodeRewriter(builder),
        session_{session},
        options_{options},
        numWorkers_{numWorkers},
        numDrivers_{numDrivers},
        oneTask_{oneTask},
        loopInputs_{loopInputs},
        statePartitioning_{std::move(statePartitioning)},
        gatherOntoOneDriver_{gatherOntoOneDriver},
        exprFactory_{builder},
        simplifier_{simplifier},
        estimateProvider_{estimateProvider} {}

  // Rewrites 'node' for a consumer that prefers nothing.
  NodeCP rewrite(NodeCP node) {
    PhysicalContext context;
    return rewrite(node, context);
  }

  // Rewriting a node is a pure function of the node and the preference it
  // receives, and a node is reached from one parent, so descend each node
  // once. 'node' receives the preference of 'context' when it can use it (see
  // 'PhysicalContext').
  NodeCP rewrite(NodeCP node, PhysicalContext& context) override {
    const auto it = rewrittenNodes_.find(node);
    if (it != rewrittenNodes_.end()) {
      return it->second;
    }
    PhysicalContext nodeContext;
    if (receivesPreference(node, context.preferredPartitionKeys)) {
      nodeContext.preferredPartitionKeys = context.preferredPartitionKeys;
    }
    if (receivesGroupingPreference(node, context.preferredGroupingKeys)) {
      nodeContext.preferredGroupingKeys = context.preferredGroupingKeys;
    }
    NodeCP rewritten =
        NodeRewriter<PhysicalContext>::rewrite(node, nodeContext);
    rewrittenNodes_.emplace(node, rewritten);
    return rewritten;
  }

  NodeCP rewriteProject(const Project* node, PhysicalContext& context)
      override {
    PlanSubstitutions moved;
    NodeCP logicalInput =
        SmallRelationExpressions{
            builder(),
            simplifier_,
            estimateProvider_,
            options_.syntacticJoinOrder}
            .rewrite(node->input(), node->exprs(), moved);
    context.preferredPartitionKeys =
        keysBeneath(node, context.preferredPartitionKeys);
    context.preferredGroupingKeys =
        keysBeneath(node, context.preferredGroupingKeys);
    NodeCP input = rewrite(logicalInput, context);
    if (input == node->input()) {
      return node;
    }
    return PrecomputeProjections::makeProject(
        input,
        moved.apply(node->exprs(), exprFactory_),
        node->outputColumns(),
        builder(),
        simplifier_);
  }

 protected:
  // True when planning 'node' never moves its input's rows between tasks or
  // drivers, so rows placed below it stay in place above it, in the same order
  // within each driver.
  static bool keepsRowsInPlace(NodeCP node) {
    switch (node->nodeType()) {
      case NodeType::kFilter:
      case NodeType::kProject:
      case NodeType::kUnnest:
      case NodeType::kObserve:
      case NodeType::kAssignUniqueId:
        return true;
      default:
        return false;
    }
  }

  // True when 'node' can use a preference for 'keys': it produces each of them
  // and either keeps its input's rows in place, is a join, or co-locates rows
  // on keys that include them.
  static bool receivesPreference(NodeCP node, const ExprVector& keys) {
    if (keys.empty() || !containsAll(node->outputColumns(), keys)) {
      return false;
    }
    return keepsRowsInPlace(node) || node->is(NodeType::kJoin) ||
        containsAll(coLocationKeys(node).outputs, keys);
  }

  // True when 'node' can use a preference for grouping on 'keys': it produces
  // each of them and either keeps its input's rows in order or is a join.
  static bool receivesGroupingPreference(NodeCP node, const ExprVector& keys) {
    return !keys.empty() && containsAll(node->outputColumns(), keys) &&
        (keepsRowsInPlace(node) || node->is(NodeType::kJoin));
  }

  // True when each of 'keys' is in 'exprs'.
  template <typename Exprs>
  static bool containsAll(const Exprs& exprs, const ExprVector& keys) {
    return std::ranges::all_of(keys, [&](ExprCP key) {
      return std::ranges::find(exprs, key) != exprs.end();
    });
  }

  // Returns the elements of 'keys' at 'positions', or all of 'keys' when
  // 'positions' is empty.
  template <typename Keys>
  static Keys keysAt(const Keys& keys, const std::vector<size_t>& positions) {
    if (positions.empty()) {
      return keys;
    }
    Keys result;
    result.reserve(positions.size());
    for (size_t i : positions) {
      result.push_back(keys[i]);
    }
    return result;
  }

  // The keys a node co-locates rows on: each group of rows with equal 'keys',
  // expressions over its input, must be on one task and one driver. 'outputs'
  // holds, per key, the column of the node's output that carries it, or the key
  // itself when it passes through. Empty for a node that co-locates nothing,
  // and for an aggregation with a global grouping set, which gathers.
  struct CoLocationKeys {
    ExprVector keys;
    ExprVector outputs;
  };

  static CoLocationKeys coLocationKeys(NodeCP node) {
    const auto passThrough = [](const ExprVector& keys) {
      return CoLocationKeys{keys, keys};
    };
    switch (node->nodeType()) {
      case NodeType::kAggregate: {
        const auto* aggregation = node->as<Aggregation>();
        if (!aggregation->globalGroupingSets().empty()) {
          return {};
        }
        const auto& keys = aggregation->groupingKeys();
        return {
            keys,
            ExprVector{
                aggregation->outputColumns().begin(),
                aggregation->outputColumns().begin() + keys.size()}};
      }
      case NodeType::kWindow:
        return passThrough(node->as<Window>()->partitionKeys());
      case NodeType::kRowNumber:
        return passThrough(node->as<RowNumber>()->partitionKeys());
      case NodeType::kTopNRowNumber:
        return passThrough(node->as<TopNRowNumber>()->partitionKeys());
      case NodeType::kEnforceDistinct:
        return passThrough(node->as<EnforceDistinct>()->distinctKeys());
      default:
        return {};
    }
  }

  // Returns the positions among the co-location keys of 'node' of the keys
  // its consumer prefers, empty when it prefers none, and replaces the
  // preference in 'context' with the one for the input of 'node': the keys
  // 'node' partitions rows on. The input prefers only those that are columns,
  // since its own output has no computed key.
  static std::vector<size_t> preferInput(
      NodeCP node,
      PhysicalContext& context) {
    const auto [keys, outputs] = coLocationKeys(node);
    std::vector<size_t> preferredPositions;
    for (ExprCP key : context.preferredPartitionKeys) {
      preferredPositions.push_back(
          std::distance(outputs.begin(), std::ranges::find(outputs, key)));
    }
    context.preferredPartitionKeys =
        columnKeys(keysAt(keys, preferredPositions));
    return preferredPositions;
  }

  // Returns the grouping preference of a node that groups rows on 'keys': all
  // of them when each is a column, else none. A computed key arrives grouped
  // from no input.
  static ExprVector groupingPreference(const ExprVector& keys) {
    const ExprVector columns = columnKeys(keys);
    return columns.size() == keys.size() ? columns : ExprVector{};
  }

  // Returns the entries of 'keys' that are columns.
  static ExprVector columnKeys(const ExprVector& keys) {
    ExprVector columns;
    for (ExprCP key : keys) {
      if (key->is(PlanType::kColumnExpr)) {
        columns.push_back(key);
      }
    }
    return columns;
  }

  // Rewrites the input of 'node', a node that co-locates rows on keys, with
  // the preference 'node' passes to it, and co-locates it on those keys.
  // Returns the co-located input and the keys, as for 'coLocate'.
  std::pair<NodeCP, ExprVector> coLocateInput(
      NodeCP node,
      PhysicalContext& context) {
    const std::vector<size_t> preferredPositions = preferInput(node, context);
    return coLocate(
        rewrite(node->inputs()[0], context),
        coLocationKeys(node).keys,
        preferredPositions);
  }

  // Returns 'keys', columns of 'project', as the input columns they copy, or
  // nothing when one of them is computed.
  static ExprVector keysBeneath(
      const Project* project,
      const ExprVector& keys) {
    ExprVector result;
    result.reserve(keys.size());
    for (ExprCP key : keys) {
      const auto it = std::ranges::find(project->outputColumns(), key);
      VELOX_CHECK(
          it != project->outputColumns().end(),
          "Preferred key must be a projection output: {}",
          key->toString());
      ExprCP expr =
          project->exprs()[std::distance(project->outputColumns().begin(), it)];
      if (!expr->is(PlanType::kColumnExpr)) {
        return {};
      }
      result.push_back(expr);
    }
    return result;
  }

  NodeCP rewriteRepeat(const Repeat* /*node*/, PhysicalContext& /*context*/)
      override {
    VELOX_UNREACHABLE("Repeat is lowered before physical planning");
  }

  NodeCP rewriteScan(const Scan* node, PhysicalContext& /*context*/) override {
    return builder().make<Scan>({
        .baseTable = node->baseTable(),
        .outputColumns = node->outputColumns(),
        .scanHandle = node->scanHandle(),
        .groupedPartitionType = node->groupedPartitionType(),
        .placement = Node::toPlacement(
            oneTask_ || node->baseTable()->layout()->runsOnCoordinator(),
            numDrivers_ == 1),
    });
  }

  NodeCP rewriteValues(const Values* node, PhysicalContext& /*context*/)
      override {
    return builder().make<Values>({
        .source = node->source(),
        .rows = node->rows(),
        .outputColumns = node->outputColumns(),
        .channels = node->channels(),
        .placement = Node::toPlacement(/*oneTask=*/true, numDrivers_ == 1),
    });
  }

  NodeCP rewriteWorkingTable(
      const WorkingTable* node,
      PhysicalContext& /*context*/) override {
    auto key = node->key();
    key.partitioning = statePartitioning_;
    key.placement = Node::toPlacement(
        oneTask_ || statePartitioning_.is(PartitionKind::kGather),
        numDrivers_ == 1);
    return builder().make<WorkingTable>(std::move(key));
  }

  // A read claims the placement of its input's plan across workers, and rows
  // spread arbitrarily across drivers.
  NodeCP rewriteInvariantTable(
      const InvariantTable* node,
      PhysicalContext& /*context*/) override {
    VELOX_CHECK_NOT_NULL(loopInputs_, "Read outside a loop's step");
    const auto it = std::ranges::find(
        *loopInputs_, node->name(), &FixedPoint::InvariantInput::name);
    VELOX_CHECK(
        it != loopInputs_->end(), "Read of a missing input: {}", node->name());
    const Partitioning& inputPartition =
        it->node->physicalProperties().globalPartition;
    const bool oneTask = oneTask_ || inputPartition.is(PartitionKind::kGather);
    return builder().make<InvariantTable>({
        .name = node->name(),
        .outputColumns = node->outputColumns(),
        .partitioning = oneTask ? Partitioning::gather(PropertyScope::kGlobal)
                                : InvariantTable::claimedPartitioning(
                                      inputPartition, node->outputColumns()),
        .placement = Node::toPlacement(oneTask, numDrivers_ == 1),
    });
  }

  // With several workers, the loop is one partitioned loop when it cannot run
  // as independent loops or its step joins the state with an input too large
  // to broadcast, and the state has keys to partition on (see
  // `planPartitionedLoop`).
  //
  // Otherwise each task that runs the anchor loops over its own anchor rows,
  // with every input of the loop placed whole on each of those tasks. Each loop
  // stops when its own delta is empty, so the loops together compute the fixed
  // point when each row of the step derives from one row of the loop state and
  // the loop has no convergence, which decides on the whole state; otherwise
  // the anchor is gathered and the loop runs on one task.
  NodeCP rewriteFixedPoint(const FixedPoint* node, PhysicalContext& context)
      override {
    NodeCP anchor = rewrite(node->anchor(), context);
    estimateProvider_.estimateLoopState(*node, anchor);

    if (numWorkers_ > 1 &&
        (!isRowLocal(node->step()) || node->convergence() != nullptr ||
         joinsInputTooLargeToBroadcast(node->step()))) {
      ExprFactory::ExprSubstitution readToState;
      WorkingTable::forEachRead(
          node->step(), node->name(), [&](const WorkingTable& read) {
            for (size_t i = 0; i < read.outputColumns().size(); ++i) {
              readToState.emplace(
                  read.outputColumns()[i], read.presentedColumns()[i]);
            }
          });
      PlanObjectSet readColumns;
      for (const auto& [readColumn, stateColumn] : readToState) {
        readColumns.add(readColumn);
      }
      // A loop over all workers runs its body on every worker, so an input
      // that ends on one task is spread over them.
      const auto inputs = placeInputs(*node, [&](NodeCP planned) {
        return isGathered(planned) ? arbitrary(planned) : planned;
      });
      NodeCP partitionedLoop = nullptr;
      if (auto keys = firstStateKeys(node->step(), readColumns)) {
        partitionedLoop = planPartitionedLoop(
            node, anchor, exprFactory_.replace(*keys, readToState), inputs);
      }
      // The state must fit `broadcast_size_limit` only when the loop has
      // another way to use several workers: a partitioned loop, or independent
      // loops. See FixedPoint.md for why.
      const bool limitReplicaSize =
          partitionedLoop != nullptr || runsIndependentLoops(*node, anchor);
      NodeCP replicatedLoop =
          planReplicatedLoop(node, anchor, limitReplicaSize, inputs);
      if (partitionedLoop != nullptr && replicatedLoop != nullptr) {
        const auto partitionedBytes = bytesPerIteration(partitionedLoop);
        const auto replicatedBytes = bytesPerIteration(replicatedLoop);
        return finishLoop(
            partitionedBytes.has_value() && replicatedBytes.has_value() &&
                    *replicatedBytes < *partitionedBytes
                ? replicatedLoop
                : partitionedLoop);
      }
      if (partitionedLoop != nullptr) {
        return finishLoop(partitionedLoop);
      }
      if (replicatedLoop != nullptr) {
        return finishLoop(replicatedLoop);
      }
    }

    return finishLoop(planLoopPerTask(node, anchor));
  }

  // Plans 'node' as loops within tasks: independent loops, each over the
  // anchor rows of the task it runs on, or one loop on one task. Each loop
  // reads every input whole, on its task.
  NodeCP planLoopPerTask(const FixedPoint* node, NodeCP anchor) {
    Partitioning statePartitioning;
    QGVector<FixedPoint::InvariantInput> inputs;
    if (numWorkers_ > 1) {
      if (!runsIndependentLoops(*node, anchor)) {
        anchor = ensureGathered(anchor);
      }
      const bool gathered = isGathered(anchor);
      inputs = placeInputs(*node, [&](NodeCP planned) {
        if (gathered && isGathered(planned)) {
          return planned;
        }
        return exchange(
            {planned,
             gathered ? Partitioning::gather(PropertyScope::kGlobal)
                      : Partitioning::globalBroadcast()});
      });
      if (gathered) {
        statePartitioning = Partitioning::gather(PropertyScope::kGlobal);
      }
    } else {
      inputs = placeInputs(*node, [](NodeCP planned) { return planned; });
    }

    PhysicalPlanRewriter taskLocal{
        builder(),
        simplifier_,
        estimateProvider_,
        session_,
        options_,
        /*numWorkers=*/1,
        numDrivers_,
        oneTask_,
        &inputs,
        statePartitioning};
    NodeCP step = taskLocal.rewrite(node->step());
    NodeCP convergence = nullptr;
    if (node->convergence() != nullptr) {
      // The convergence of a loop on one task is one plan, which Velox runs on
      // one driver.
      PhysicalPlanRewriter oneDriver{
          builder(),
          simplifier_,
          estimateProvider_,
          session_,
          options_,
          /*numWorkers=*/1,
          /*numDrivers=*/1,
          oneTask_,
          &inputs,
          statePartitioning};
      convergence = oneDriver.rewrite(node->convergence());
    }
    auto key = node->key();
    key.anchor = anchor;
    key.step = step;
    key.convergence = convergence;
    key.invariantInputs = std::move(inputs);
    return builder().make<FixedPoint>(std::move(key));
  }

  // Returns the inputs of 'node' planned for this plan, each then placed by
  // 'place' as the loop needs.
  QGVector<FixedPoint::InvariantInput> placeInputs(
      const FixedPoint& node,
      const std::function<NodeCP(NodeCP)>& place) {
    QGVector<FixedPoint::InvariantInput> inputs;
    for (const auto& input : node.invariantInputs()) {
      inputs.push_back({input.name, place(rewrite(input.node))});
    }
    return inputs;
  }

  // Finishes 'loop', a placed fixed point. Each exchange between workers its
  // step puts over a read, and each join of two reads, runs once in an input,
  // and each join that can probe a hash table built once becomes an
  // `InvariantHashJoin`.
  NodeCP finishLoop(NodeCP loop) {
    FixedPoint::Key key = FixedPoint::withInvariantInputs(
        loop->as<FixedPoint>()->key(), builder());
    InvariantHashJoins hashJoins{builder()};
    key.step = hashJoins.rewrite(key.step);
    if (key.convergence != nullptr) {
      key.convergence = hashJoins.rewrite(key.convergence);
    }
    return builder().make<FixedPoint>(std::move(key));
  }

  // Makes each join that `Join::canBuildLoopInvariant` accepts, whose right
  // input is a read whose placement gives every probe row its matches, an
  // `InvariantHashJoin` that probes the read's input.
  class InvariantHashJoins : public NodeRewriter<> {
   public:
    explicit InvariantHashJoins(Builder& builder) : NodeRewriter<>(builder) {}

    using NodeRewriter<>::rewrite;

   protected:
    NodeCP rewriteJoin(const Join* node, NoContext& context) override {
      if (!node->right()->is(NodeType::kInvariantTable) ||
          !Join::canBuildLoopInvariant(
              node->joinType(),
              node->rightKeys(),
              node->nullAsValue(),
              node->left(),
              node->right())) {
        return NodeRewriter<>::rewriteJoin(node, context);
      }
      NodeCP probe = rewrite(node->left(), context);
      const auto* read = node->right()->as<InvariantTable>();
      const ColumnVector buildKeys = toColumns(node->rightKeys());
      if (!InvariantHashJoin::findsMatches(
              probe->physicalProperties().globalPartition,
              node->leftKeys(),
              read->partitioning(),
              buildKeys)) {
        return withLeft(*node, probe);
      }
      return builder().make<InvariantHashJoin>({
          .probe = probe,
          .name = read->name(),
          .probeKeys = node->leftKeys(),
          .buildKeys = buildKeys,
          .buildColumns = read->outputColumns(),
          .filter = node->filter(),
          .outputColumns = node->outputColumns(),
          .sourceColumns = node->sourceColumns(),
          .buildPartitioning = read->partitioning(),
      });
    }

   private:
    // Returns 'join' with 'left' in place of its left input.
    NodeCP withLeft(const Join& join, NodeCP left) {
      if (left == join.left()) {
        return &join;
      }
      auto key = join.key();
      key.left = left;
      return builder().make<Join>(std::move(key));
    }
  };

  // Plans 'node' as one loop over all workers, whose step is planned with the
  // query's workers. 'keys' are the step's first keys, expressions over the
  // state's columns (see `firstStateKeys`). The anchor is repartitioned on them
  // so the first iteration finds its rows in place. When every key is a state
  // column, the state stays hash-partitioned on them: the step's output is
  // repartitioned on them for the next iteration. Otherwise the state read
  // claims no partitioning and the step repartitions what it needs. Returns
  // null when the planned step would move the state other than by hash: the
  // loop's body then has no single width.
  NodeCP planPartitionedLoop(
      const FixedPoint* node,
      NodeCP anchor,
      const ExprVector& keys,
      const QGVector<FixedPoint::InvariantInput>& inputs) {
    // Rewrites the keys over the columns of a branch whose columns line up
    // with the state's.
    const auto keysOver = [&](const ColumnVector& branchColumns) {
      ExprFactory::ExprSubstitution substitution;
      for (size_t i = 0; i < branchColumns.size(); ++i) {
        substitution.emplace(node->outputColumns()[i], branchColumns[i]);
      }
      return exprFactory_.replace(keys, substitution);
    };
    anchor = ensurePartitionedOn(anchor, keysOver(node->sourceColumns()));

    const bool keyedState = std::ranges::all_of(
        keys, [](ExprCP key) { return key->is(PlanType::kColumnExpr); });
    const Partitioning statePartitioning = keyedState
        ? Partitioning::hash(PropertyScope::kGlobal, keys)
        : Partitioning{};
    PhysicalPlanRewriter partitioned{
        builder(),
        simplifier_,
        estimateProvider_,
        session_,
        options_,
        numWorkers_,
        numDrivers_,
        oneTask_,
        &inputs,
        statePartitioning};
    PhysicalContext stepContext;
    if (keyedState) {
      stepContext.preferredPartitionKeys =
          keysOver(node->step()->outputColumns());
    }
    NodeCP step = partitioned.rewrite(node->step(), stepContext);
    if (keyedState) {
      step = ensurePartitionedOn(step, keysOver(step->outputColumns()));
    }
    if (!movesStateByHash(step)) {
      return nullptr;
    }

    // The convergence is gathered, so the loop's workers stop on one answer.
    // Velox runs the stage that reads the gathers on worker 0, on one driver.
    PhysicalPlanRewriter partitionedConvergence{
        builder(),
        simplifier_,
        estimateProvider_,
        session_,
        options_,
        numWorkers_,
        numDrivers_,
        oneTask_,
        &inputs,
        statePartitioning,
        /*gatherOntoOneDriver=*/true};
    NodeCP convergence =
        partitionedConvergence.ensureGathered(partitionedConvergence.rewrite(
            node->convergence() != nullptr ? node->convergence()
                                           : emptyDeltaCheck(node)));

    auto key = node->key();
    key.anchor = anchor;
    key.step = step;
    key.convergence = convergence;
    key.invariantInputs = inputs;
    return builder().make<FixedPoint>(std::move(key));
  }

  // Plans 'node' as one loop over all workers with its state replicated on
  // every worker. The anchor is broadcast, every read of the state holds all of
  // it, and the step is planned with the query's workers; its output is
  // broadcast for the next iteration unless it is replicated already. The
  // convergence is planned over the state with no exchange: worker 0 decides on
  // its own replica. Returns null when the loop appends to its state, the
  // planned step moves no rows between workers, so that every worker would
  // repeat the same work, or the convergence moves the state. With
  // 'limitSize', also returns null when the state or another input the step
  // broadcasts does not fit `broadcast_size_limit`.
  NodeCP planReplicatedLoop(
      const FixedPoint* node,
      NodeCP anchor,
      bool limitSize,
      const QGVector<FixedPoint::InvariantInput>& inputs) {
    if (node->mode() != FixedPointMode::kReplace ||
        (limitSize && !broadcastFits(node))) {
      return nullptr;
    }
    anchor = exchange({anchor, Partitioning::globalBroadcast()});

    PhysicalPlanRewriter replicated{
        builder(),
        simplifier_,
        estimateProvider_,
        session_,
        options_,
        numWorkers_,
        numDrivers_,
        oneTask_,
        &inputs,
        Partitioning::globalBroadcast()};
    NodeCP step = replicated.rewrite(node->step());
    if (!step->physicalProperties().globalPartition.is(
            PartitionKind::kBroadcast)) {
      step = exchange({step, Partitioning::globalBroadcast()});
    }
    // A convergence that moves no state is one plan, which Velox runs on one
    // driver.
    PhysicalPlanRewriter oneDriver{
        builder(),
        simplifier_,
        estimateProvider_,
        session_,
        options_,
        numWorkers_,
        /*numDrivers=*/1,
        oneTask_,
        &inputs,
        Partitioning::globalBroadcast()};
    NodeCP convergence = oneDriver.rewrite(
        node->convergence() != nullptr ? node->convergence()
                                       : emptyDeltaCheck(node));
    if (!FixedPoint::movesState(step) || (limitSize && !broadcastsFit(step)) ||
        FixedPoint::movesState(convergence)) {
      return nullptr;
    }

    auto key = node->key();
    key.anchor = anchor;
    key.step = step;
    key.convergence = convergence;
    key.invariantInputs = inputs;
    return builder().make<FixedPoint>(std::move(key));
  }

  // Returns the bytes the step and the convergence of 'loop', a placed fixed
  // point, move between workers in each iteration: each exchange between
  // workers of rows derived from the state moves its input's estimated size,
  // once per worker for a broadcast. Exchanges of inputs that read no state
  // run once and are left out. Unknown when an exchanged input's size is.
  std::optional<float> bytesPerIteration(NodeCP loop) {
    std::optional<float> total = 0;
    std::function<void(NodeCP)> visit = [&](NodeCP node) {
      if (node->is(NodeType::kExchange)) {
        const auto* exchange = node->as<Exchange>();
        if (!exchange->partitioning().isDriver() &&
            !exchange->input()->requiredStates().empty()) {
          const auto size = estimatedSize(exchange->input());
          if (!size.has_value() || !total.has_value()) {
            total = std::nullopt;
          } else {
            *total += exchange->partitioning().is(PartitionKind::kBroadcast)
                ? *size * numWorkers_
                : *size;
          }
        }
      }
      for (NodeCP input : node->inputs()) {
        visit(input);
      }
    };
    const auto* fixedPoint = loop->as<FixedPoint>();
    visit(fixedPoint->step());
    visit(fixedPoint->convergence());
    return total;
  }

  // True when every broadcast exchange in 'node' copies an input that fits
  // `broadcast_size_limit`.
  bool broadcastsFit(NodeCP node) {
    if (node->is(NodeType::kExchange)) {
      const auto* exchange = node->as<Exchange>();
      if (exchange->partitioning().is(PartitionKind::kBroadcast) &&
          !broadcastFits(exchange->input())) {
        return false;
      }
    }
    return std::ranges::all_of(
        node->inputs(), [&](NodeCP input) { return broadcastsFit(input); });
  }

  // Returns a check over 'node''s latest delta that is true when the delta has
  // no rows: `count(*) = 0`. Planned with the loop's workers, it counts each
  // worker's rows and adds up the counts on one task.
  NodeCP emptyDeltaCheck(const FixedPoint* node) {
    VELOX_USER_CHECK_NOT_NULL(
        builder().functionNames().equality,
        "A partitioned fixed point needs an equality function");

    ColumnVector deltaColumns;
    deltaColumns.reserve(node->outputColumns().size());
    for (ColumnCP column : node->outputColumns()) {
      deltaColumns.push_back(Column::createWithUnknownValue(column));
    }
    NodeCP delta = builder().make<WorkingTable>({
        .name = node->name(),
        .stateColumns = node->outputColumns(),
        .presentedColumns = node->outputColumns(),
        .keyColumns = node->keyColumns(),
        .outputColumns = std::move(deltaColumns),
        .readMode = WorkingTableReadMode::kLatestDelta,
    });
    const TypeCP bigint = toType(velox::BIGINT());
    const Value oneRow{bigint, 1};
    ColumnCP numRows = Column::create("num_rows", oneRow);
    NodeCP count = builder().make<Aggregation>({
        .input = delta,
        .aggregates = {exprFactory_.makeCountStar(oneRow)},
        .outputColumns = {numRows},
    });
    return builder().make<Project>(
        {count,
         {exprFactory_.makeEq(
             numRows,
             builder().makeLiteral(velox::Variant(int64_t{0}), bigint))},
         {Column::createBoolean("converged")}});
  }

  // Returns 'input', with its own columns, hash-partitioned on 'keys',
  // expressions over its columns.
  NodeCP ensurePartitionedOn(NodeCP input, const ExprVector& keys) {
    if (input->physicalProperties().globalPartition.sameClassAs(
            Partitioning::hash(PropertyScope::kGlobal, keys))) {
      return input;
    }
    auto [keyed, columnKeys] = PrecomputeProjections::materializeKeys(
        input, keys, builder(), simplifier_);
    NodeCP partitioned = partition(keyed, columnKeys);
    if (partitioned->outputColumns() == input->outputColumns()) {
      return partitioned;
    }
    return builder().make<Project>(
        {partitioned, toExprs(input->outputColumns()), input->outputColumns()});
  }

  // Returns the keys of the first operation above a state read that needs
  // its input partitioned: a join's keys on the state's side, the probe keys
  // of a join with a loop input's hash table, or an aggregation's grouping
  // keys. Follows the input that reads the latest delta, which becomes the
  // next state, over one that reads only the accumulated rows; among several,
  // the last. The anchor is placed by the same keys, so they must read only
  // 'readColumns', the columns of the state's reads; returns nullopt when one
  // reads a column the step computes, such as an unnest's output.
  static std::optional<ExprVector> firstStateKeys(
      NodeCP node,
      const PlanObjectSet& readColumns) {
    NodeCP stateInput = nullptr;
    for (NodeCP input : node->inputs()) {
      if (!input->requiredStates().empty() &&
          (stateInput == nullptr || readsLatestDelta(input) ||
           !readsLatestDelta(stateInput))) {
        stateInput = input;
      }
    }
    if (stateInput == nullptr) {
      return std::nullopt;
    }
    if (auto keys = firstStateKeys(stateInput, readColumns)) {
      return keys;
    }

    const ExprVector* keys = nullptr;
    if (node->is(NodeType::kJoin)) {
      const auto* join = node->as<Join>();
      keys =
          stateInput == join->left() ? &join->leftKeys() : &join->rightKeys();
    } else if (node->is(NodeType::kInvariantHashJoin)) {
      keys = &node->as<InvariantHashJoin>()->probeKeys();
    } else if (node->is(NodeType::kAggregate)) {
      keys = &node->as<Aggregation>()->groupingKeys();
    }
    if (keys == nullptr || keys->empty() ||
        !readColumns.containsColumns(*keys)) {
      return std::nullopt;
    }
    return *keys;
  }

  // True when 'node' reads the latest delta of a recursive state.
  static bool readsLatestDelta(NodeCP node) {
    if (node->is(NodeType::kWorkingTable)) {
      return node->as<WorkingTable>()->readMode() ==
          WorkingTableReadMode::kLatestDelta;
    }
    return std::ranges::any_of(node->inputs(), [](NodeCP input) {
      return !input->requiredStates().empty() && readsLatestDelta(input);
    });
  }

  // True when 'node' joins the recursive state with a loop input that does not
  // fit the broadcast limit.
  bool joinsInputTooLargeToBroadcast(NodeCP node) {
    for (NodeCP input : node->inputs()) {
      if (input->requiredStates().empty()) {
        if (node->is(NodeType::kJoin) && !broadcastFits(input)) {
          return true;
        }
      } else if (joinsInputTooLargeToBroadcast(input)) {
        return true;
      }
    }
    return false;
  }

  // True when every exchange between workers in 'node' that moves rows
  // derived from the state is a standard hash repartition.
  static bool movesStateByHash(NodeCP node) {
    if (node->requiredStates().empty()) {
      return true;
    }
    if (node->is(NodeType::kExchange)) {
      const auto& partitioning = node->as<Exchange>()->partitioning();
      if (!partitioning.isDriver() &&
          (!partitioning.is(PartitionKind::kPartitioned) ||
           partitioning.partitionType != nullptr)) {
        return false;
      }
    }
    return std::ranges::all_of(node->inputs(), movesStateByHash);
  }

  // Returns output bytes from a point cardinality estimate, or nullopt when the
  // estimate is unavailable.
  std::optional<float> estimatedSize(NodeCP node) {
    const auto cardinality = estimateProvider_.estimate(node).cardinality;
    if (!cardinality.has_value()) {
      return std::nullopt;
    }
    return *cardinality * std::max<float>(1, byteSize(node->outputColumns()));
  }

  // Chooses the build side of inner, left, and right joins. In a loop's step,
  // a loop-invariant input goes on the build side (see
  // `Join::loopInvariantSide`). Next, the single-row input of an inner join
  // without keys does. Otherwise the smaller input does when both inputs have
  // point estimates, and the written orientation stays when not. A
  // distributed keyless left or right join instead puts its non-preserved input
  // on the build side so that input can be broadcast.
  Join::Key chooseBuildSide(Join::Key join) {
    if (numWorkers_ > 1 && join.leftKeys.empty()) {
      if (join.joinType == velox::core::JoinType::kLeft) {
        return join;
      }
      if (join.joinType == velox::core::JoinType::kRight) {
        join.swapInputs();
        return join;
      }
    }

    const Join::Sides loopInvariant = Join::loopInvariantSide(
        join.joinType,
        !join.leftKeys.empty(),
        join.nullAsValue,
        {
            .left = !join.left->requiredStates().empty(),
            .right = !join.right->requiredStates().empty(),
        });
    if (loopInvariant.right) {
      return join;
    }
    if (loopInvariant.left) {
      join.swapInputs();
      return join;
    }

    if (buildOnSingleRowInput(join)) {
      return join;
    }

    if (join.joinType != velox::core::JoinType::kInner &&
        join.joinType != velox::core::JoinType::kLeft &&
        join.joinType != velox::core::JoinType::kRight) {
      return join;
    }

    if (isEstimatedSmaller(join.left, join.right)) {
      join.swapInputs();
    }
    return join;
  }

  // Puts the single-row input of 'join' on the build side. Returns whether
  // 'join' has one.
  static bool buildOnSingleRowInput(Join::Key& join) {
    const Join::Sides side = Join::singleRowBuildSide(
        join.joinType, !join.leftKeys.empty(), join.left, join.right);
    if (side.left) {
      join.swapInputs();
    }
    return side.left || side.right;
  }

  // Returns true if 'node' is estimated to output fewer bytes than 'other'.
  // False when either estimate is unavailable.
  bool isEstimatedSmaller(NodeCP node, NodeCP other) {
    const auto size = estimatedSize(node);
    const auto otherSize = estimatedSize(other);
    return size.has_value() && otherSize.has_value() && *size < *otherSize;
  }

  // Returns whether 'node' fits the per-worker broadcast limit.
  bool broadcastFits(NodeCP node) {
    return CostModel::broadcastSizeIfFits(
               estimateProvider_.estimate(node).cardinality,
               byteSize(node->outputColumns()),
               options_.broadcastSizeLimit)
        .has_value();
  }

  // Returns whether copying 'build' to every task of the probe's stage moves
  // fewer bytes than repartitioning 'probe'.
  bool broadcastMovesLess(NodeCP probe, NodeCP build) {
    if (!broadcastFits(build)) {
      return false;
    }
    const auto partitionBytes = estimatedSize(probe);
    const auto buildBytes = estimatedSize(build);
    return partitionBytes.has_value() && buildBytes.has_value() &&
        *buildBytes *
            probe->physicalProperties().globalPartition.numStageTasks(
                numWorkers_, options_.hashStageTasks(numWorkers_)) <
        *partitionBytes;
  }

  // Rewrites both inputs and copies the join properties.
  Join::Key rewriteJoinInputs(const Join* node, PhysicalContext& context) {
    return {
        .left = rewrite(node->left(), context),
        .right = rewrite(node->right(), context),
        .joinType = node->joinType(),
        .leftKeys = node->leftKeys(),
        .rightKeys = node->rightKeys(),
        .filter = node->filter(),
        .nullAware = node->nullAware(),
        .nullAsValue = node->nullAsValue(),
        .outputColumns = node->outputColumns(),
        .sourceColumns = node->sourceColumns(),
    };
  }

  NodeCP makeDriverPhysicalJoin(Join::Key join) {
    // Counting joins maintain per-key build counters per driver, so equal
    // probe keys must reach one driver.
    if (velox::core::isCountingJoin(join.joinType)) {
      std::tie(join.left, join.leftKeys) =
          ensureDriverCoLocated(join.left, join.leftKeys);
    }
    const Join::Sides inputsWithParts = filterInputs(join);
    return PhysicalJoin::makeJoin(
        std::move(join), inputsWithParts, builder(), simplifier_);
  }

  // See 'JoinTreeEmitter::Factory::makePartialAggregation'. Skips an input
  // whose rows are unique. Skips an input without columns: grouping on no keys
  // would aggregate globally and emit a row from empty input.
  NodeCP partialAggregation(NodeCP input) {
    const ExprVector columns = toExprs(input->outputColumns());
    if (columns.empty() || !mayRepeat(input, columns)) {
      return input;
    }
    return builder().make<Aggregation>({
        .input = input,
        .groupingKeys = columns,
        .outputColumns = input->outputColumns(),
        .step = AggregateStep::kPartial,
    });
  }

  // True when 'input' may have several rows with the same values of 'keys' on
  // one driver: no unique key of 'input', across tasks or within a driver,
  // lies within the column keys. A partial aggregation on 'keys' combines rows
  // only then. The decision reads no estimate: Velox abandons a partial
  // aggregation that does not reduce its input.
  static bool mayRepeat(NodeCP input, const ExprVector& keys) {
    PlanObjectSet columns;
    for (ExprCP key : keys) {
      if (key->is(PlanType::kColumnExpr)) {
        columns.add(key);
      }
    }
    const auto withinKeys = [&](const PlanObjectSet& unique) {
      return unique.isSubset(columns);
    };
    const PhysicalProperties& properties = input->physicalProperties();
    return std::ranges::none_of(properties.globalUnique, withinKeys) &&
        std::ranges::none_of(properties.driverUnique, withinKeys);
  }

  // Returns the inputs of 'join' that compute the parts of its filter that
  // read only them: those with fewer rows than the pairs the join matches on
  // its keys, on each of which it evaluates its filter. A join without keys
  // matches every pair, so both inputs do.
  Join::Sides filterInputs(const Join::Key& join) {
    if (join.filter.empty()) {
      return {};
    }
    if (join.leftKeys.empty()) {
      return {.left = true, .right = true};
    }
    const Estimate& left = estimateProvider_.estimate(join.left);
    const Estimate& right = estimateProvider_.estimate(join.right);
    ConstraintMap constraints = left.constraints;
    constraints.insert(right.constraints.begin(), right.constraints.end());
    const std::optional<float> pairs = JoinFanout::estimateJoinCardinality(
        left.cardinality,
        right.cardinality,
        join.leftKeys,
        join.rightKeys,
        join.nullAsValue,
        constraints);
    return {
        .left =
            hasFewerRows(join.left, pairs, {&join.right, 1}, estimateProvider_),
        .right =
            hasFewerRows(join.right, pairs, {&join.left, 1}, estimateProvider_),
    };
  }

  // Adds the exchanges required by a join outside DPhyp and translates it. A
  // join without keys runs as a nested loop join, which has semi and anti
  // joins in left form only, so a right semi or anti join without keys takes
  // its left form first.
  NodeCP makePhysicalJoin(Join::Key join) {
    if (join.leftKeys.empty() &&
        !velox::core::NestedLoopJoinNode::isSupported(join.joinType)) {
      join.swapInputs();
    }
    placeJoinInputs(
        join.joinType,
        join.nullAware,
        join.filter,
        join.left,
        join.right,
        join.leftKeys,
        join.rightKeys);
    return makeDriverPhysicalJoin(std::move(join));
  }

  // Adds the exchanges that bring the rows a join of 'joinType' matches to the
  // same worker: the inputs of a join and of a vector search, whose output
  // rows are each tied to one row of each input. Rewrites 'filter' to read the
  // partition keys it computes. An existence side hash partitioned or
  // broadcast here gets a partial aggregation below its exchange.
  void placeJoinInputs(
      velox::core::JoinType joinType,
      bool nullAware,
      ExprVector& filter,
      NodeCP& left,
      NodeCP& right,
      ExprVector& leftKeys,
      ExprVector& rightKeys) {
    if (numWorkers_ <= 1) {
      return;
    }
    if (isReplicated(left) || isReplicated(right)) {
      placeReplicatedInputs(joinType, left, right);
      return;
    }
    const Join::Sides existence =
        Join::existenceSide(joinType, leftKeys, rightKeys, filter);
    if (leftKeys.empty()) {
      placeUnpartitionedInputs(joinType, existence, left, right);
      return;
    }
    // An already partitioned side can co-locate the join without a full
    // shuffle. A null-aware anti/semi join shuffles both sides: it partitions
    // on its keys with the existence side's NULL keys replicated, or on its
    // correlation's columns.
    // TODO: Reuse an existing partitioning on the correlation's columns.
    if (!nullAware &&
        coPartitionJoinSides(
            left,
            right,
            leftKeys,
            rightKeys,
            Join::canBroadcastBuild(joinType))) {
      return;
    }
    std::tie(left, leftKeys) = PrecomputeProjections::materializeKeys(
        left, leftKeys, builder(), simplifier_);
    std::tie(right, rightKeys) = PrecomputeProjections::materializeKeys(
        right, rightKeys, builder(), simplifier_);
    const auto partitionKeys = Join::hashPartitionKeys(
        nullAware,
        leftKeys,
        rightKeys,
        filter,
        PlanObjectSet::fromObjects(left->outputColumns()),
        PlanObjectSet::fromObjects(right->outputColumns()));
    if (!partitionKeys.has_value()) {
      placeUnpartitionedInputs(joinType, existence, left, right);
      return;
    }
    const bool rightIsBuild = Join::canBroadcastBuild(joinType);
    if (rightIsBuild && broadcastFits(right)) {
      right =
          replicate(existence.right ? partialAggregation(right) : right, left);
      return;
    }
    if (existence.left) {
      left = partialAggregation(left);
    }
    if (existence.right) {
      right = partialAggregation(right);
    }
    ExprVector leftPartitionKeys;
    ExprVector rightPartitionKeys;
    std::tie(left, leftPartitionKeys) = PrecomputeProjections::materializeKeys(
        left, partitionKeys->leftKeys, builder(), simplifier_);
    std::tie(right, rightPartitionKeys) =
        PrecomputeProjections::materializeKeys(
            right, partitionKeys->rightKeys, builder(), simplifier_);
    // The filter reads an expression partition key as the column computed for
    // it.
    ExprFactory::ExprSubstitution computedKeys;
    for (size_t i = 0; i < leftPartitionKeys.size(); ++i) {
      computedKeys.emplace(partitionKeys->leftKeys[i], leftPartitionKeys[i]);
      computedKeys.emplace(partitionKeys->rightKeys[i], rightPartitionKeys[i]);
    }
    filter = exprFactory_.replace(filter, computedKeys);
    // The existence side of a null-aware join is the build when the right
    // side builds.
    const bool replicateNulls = partitionKeys->replicateNullsAndAny;
    left = partition(left, leftPartitionKeys, replicateNulls && !rightIsBuild);
    right =
        partition(right, rightPartitionKeys, replicateNulls && rightIsBuild);
  }

  // Places the inputs of a join that cannot be hash partitioned: replicates
  // the build when the join allows it, else runs the join on one task. A
  // replicated existence side gets a partial aggregation below its exchange.
  void placeUnpartitionedInputs(
      velox::core::JoinType joinType,
      const Join::Sides& existence,
      NodeCP& left,
      NodeCP& right) {
    if (Join::canBroadcastBuild(joinType)) {
      right =
          replicate(existence.right ? partialAggregation(right) : right, left);
    } else {
      left = ensureGathered(left);
      right = ensureGathered(right);
    }
  }

  // Places the inputs of a join with an input replicated on every worker. A
  // replicated build joins a probe where the probe's rows are, when the join
  // preserves no build rows, and a replicated probe joins a scattered build
  // where the build's rows are, when the join allows it (see
  // `Join::canBroadcastProbe`). Otherwise the other input is broadcast too
  // and the join runs on each worker over both copies.
  void placeReplicatedInputs(
      velox::core::JoinType joinType,
      NodeCP& left,
      NodeCP& right) {
    const bool leftReplicated = isReplicated(left);
    if (Join::keepsReplicatedInputs(
            joinType, leftReplicated, isReplicated(right))) {
      return;
    }
    NodeCP& scattered = leftReplicated ? right : left;
    scattered = exchange({scattered, Partitioning::globalBroadcast()});
  }

  // True when every task holds all of 'input'.
  static bool isReplicated(NodeCP input) {
    return input->physicalProperties().globalPartition.is(
        PartitionKind::kBroadcast);
  }

  // Keeps the written join tree while choosing the build side automatically.
  NodeCP rewriteFallbackJoin(const Join* node, PhysicalContext& context) {
    return makePhysicalJoin(chooseBuildSide(rewriteJoinInputs(node, context)));
  }

  // Builds the joins and partial aggregations of the tree 'emitJoinTree'
  // emits:
  //   - For a tree DPhyp chose, a join within a component uses the exchanges
  //     DPhyp placed, and a join that combines components places its inputs.
  //   - For the written join order, every join chooses its build side and
  //     places its inputs.
  class JoinStepFactory : public JoinTreeEmitter::Factory {
   public:
    JoinStepFactory(PhysicalPlanRewriter& rewriter, bool writtenOrder)
        : rewriter_{rewriter}, writtenOrder_{writtenOrder} {}

    NodeCP makeJoin(Join::Key join) override {
      return writtenOrder_ ? rewriter_.makePhysicalJoin(
                                 rewriter_.chooseBuildSide(std::move(join)))
                           : rewriter_.makeDriverPhysicalJoin(std::move(join));
    }

    NodeCP makeCrossJoin(Join::Key join) override {
      return writtenOrder_ ? makeJoin(std::move(join))
                           : rewriter_.makePhysicalJoin(std::move(join));
    }

    NodeCP makePartialAggregation(NodeCP input) override {
      return rewriter_.partialAggregation(input);
    }

   private:
    PhysicalPlanRewriter& rewriter_;
    const bool writtenOrder_;
  };

  // Emits the join tree rooted at 'roots', one root per connected component.
  // 'writtenOrder' says the roots join in the written order. Its joins place
  // their inputs, so the emitter runs with one worker when combining
  // components and adds no replication of its own.
  NodeCP emitJoinTree(
      const JoinHypergraph& graph,
      const std::vector<MemoOpCP>& roots,
      const ColumnVector& outputColumns,
      bool writtenOrder) {
    JoinStepFactory factory{*this, writtenOrder};
    const bool combinesComponents = roots.size() > 1;
    JoinTreeEmitter emitter{
        graph,
        builder(),
        simplifier_,
        writtenOrder && combinesComponents ? 1 : numWorkers_,
        /*oneDriverPerTask=*/numDrivers_ == 1,
        factory};
    return combinesComponents ? emitter.emitComponents(roots, outputColumns)
                              : emitter.emit(roots.front(), outputColumns);
  }

  // Plans a graph with DPhyp, falling back to written-order planning when
  // enumeration does not produce a root. A connected graph ends on the root
  // `DPhyp::enumerate` picks for 'preferredKeys' and 'groupingKeys'.
  NodeCP planJoinGraph(
      const JoinHypergraph& graph,
      const std::vector<RelationSet>& components,
      const ColumnVector& outputColumns,
      const ExprVector& preferredKeys,
      const ExprVector& groupingKeys) {
    DefaultCostModel costModel{estimateProvider_};
    DPhyp dphyp{
        graph,
        costModel,
        builder(),
        options_.dphypEnumerationBudget,
        numWorkers_,
        options_.hashStageTasks(numWorkers_),
        options_.broadcastSizeLimit,
        session_.cancellationToken()};
    std::vector<MemoOpCP> roots;
    if (components.size() == 1) {
      if (MemoOpCP root = dphyp.enumerate(preferredKeys, groupingKeys);
          root != nullptr) {
        roots.push_back(root);
      }
    } else {
      roots = dphyp.enumerate(components);
    }

    if (!roots.empty()) {
      return emitJoinTree(graph, roots, outputColumns, /*writtenOrder=*/false);
    }
    roots = dphyp.joinInWrittenOrder(components);
    if (roots.empty()) {
      return nullptr;
    }
    return emitJoinTree(graph, roots, outputColumns, /*writtenOrder=*/true);
  }

  // A Filter directly above a join is planned with the cluster under that join.
  NodeCP rewriteFilter(const Filter* node, PhysicalContext& context) override {
    if (!options_.syntacticJoinOrder && node->input()->is(NodeType::kJoin)) {
      return planJoins(node->input()->as<Join>(), node, context);
    }
    return NodeRewriter::rewriteFilter(node, context);
  }

  NodeCP rewriteJoin(const Join* node, PhysicalContext& context) override {
    // Syntactic mode keeps every join in query order, including its input
    // orientation, except that the single-row input of an inner join without
    // keys goes on the build side, and a right semi or anti join without keys
    // takes its left form (see `makePhysicalJoin`).
    if (options_.syntacticJoinOrder) {
      context.preferredPartitionKeys.clear();
      Join::Key join = rewriteJoinInputs(node, context);
      buildOnSingleRowInput(join);
      return makePhysicalJoin(std::move(join));
    }
    return planJoins(node, /*filter=*/nullptr, context);
  }

  // Orders the cluster of joins under 'node'. With 'filter', the Filter
  // directly above 'node', the cluster places the Filter's predicates when it
  // can take them in, and the Filter stays on top otherwise.
  NodeCP
  planJoins(const Join* node, const Filter* filter, PhysicalContext& context) {
    // The cluster picks its plan by the preferences; its relations get none.
    const ExprVector preferredKeys =
        std::exchange(context.preferredPartitionKeys, {});
    const ExprVector groupingKeys =
        std::exchange(context.preferredGroupingKeys, {});
    auto withFilter = [&](NodeCP joins) {
      return filter == nullptr
          ? joins
          : builder().make<Filter>({joins, filter->predicates()});
    };
    // The written join tree places no predicate of the Filter.
    auto fallback = [&]() {
      return withFilter(rewriteFallbackJoin(node, context));
    };
    std::optional<PlannedCluster> planned =
        planCluster(node, filter, /*syntacticJoinOrder=*/false);
    if (!planned.has_value()) {
      return fallback();
    }
    CollectedJoinCluster& collected = planned->collected;
    const folly::F14FastSet<const Join*>& opaqueJoins = planned->opaqueJoins;

    std::vector<NodeCP> rewrittenLeaves;
    auto buildGraph = [&]() {
      rewrittenLeaves.clear();
      rewrittenLeaves.reserve(collected.cluster.leaves.size());
      for (NodeCP leaf : collected.cluster.leaves) {
        rewrittenLeaves.push_back(rewrite(leaf, context));
      }
      return HypergraphBuilder::build(
          collected.cluster, rewrittenLeaves, estimateProvider_, builder());
    };

    JoinHypergraph graph = buildGraph();

    // Dissolving a cross join can strand a correlation-only relation (in an
    // edge's TES but no edge's key endpoints), which DPhyp cannot assemble.
    // Redo without dissolving so that relation stays bundled with its
    // cross-join partner. Clusters that benefit from dissolution have no
    // stranded relation and keep the dissolved form.
    if (hasEndpointStrandedRelation(graph)) {
      collected = collectJoinCluster(
          node,
          filter,
          /*dissolveCrossJoins=*/false,
          opaqueJoins);
      if (!collected.fitsRelationSet()) {
        return fallback();
      }
      graph = buildGraph();
    }

    const std::vector<RelationSet> components = connectedComponents(graph);

    const FreeUnnestPlacement freePlacement =
        planFreeUnnests(collected.freeUnnests, node->outputColumns());
    graph.setTargetColumns(
        PlanObjectSet::fromObjects(freePlacement.graphOutputColumns));
    NodeCP joinTree = planJoinGraph(
        graph,
        components,
        freePlacement.graphOutputColumns,
        preferredKeys,
        groupingKeys);
    if (joinTree == nullptr) {
      return fallback();
    }
    NodeCP joins = placeFreeUnnests(
        joinTree, freePlacement, node->outputColumns(), builder(), simplifier_);
    return collected.cluster.absorbedPredicates.empty() ? withFilter(joins)
                                                        : joins;
  }

  // An exchange by 'key', with the placement of the rows after it, which run
  // one driver per task when 'oneDriverPerTask'.
  NodeCP exchange(Exchange::Key key, bool oneDriverPerTask) {
    key.placement =
        Exchange::placementAfter(key.input, key.partitioning, oneDriverPerTask);
    return builder().make<Exchange>(std::move(key));
  }

  // An exchange by 'key' whose rows run this rewriter's drivers per task, or
  // one driver after a gather between workers with 'gatherOntoOneDriver_'.
  NodeCP exchange(Exchange::Key key) {
    const bool oneDriverPerTask = numDrivers_ == 1 ||
        (gatherOntoOneDriver_ && key.partitioning.isGlobal() &&
         key.partitioning.is(PartitionKind::kGather));
    return exchange(std::move(key), oneDriverPerTask);
  }

  // Remote exchanges that unconditionally establish a partitioning on 'input'.
  NodeCP gather(NodeCP input) {
    return exchange({input, Partitioning::gather(PropertyScope::kGlobal)});
  }

  // An order-preserving gather: merges the sorted per-task streams (the input
  // must already be sorted on 'orderKeys') onto one task, lowering to a Velox
  // MergeExchange.
  NodeCP gatherMerge(
      NodeCP input,
      const ExprVector& orderKeys,
      const OrderTypeVector& orderTypes) {
    return exchange(
        {input,
         Partitioning::gatherMerge(
             PropertyScope::kGlobal, orderKeys, orderTypes)});
  }

  NodeCP partition(
      NodeCP input,
      const ExprVector& keys,
      bool replicateNullsAndAny = false) {
    return exchange(
        {input,
         Partitioning::hash(
             PropertyScope::kGlobal, keys, replicateNullsAndAny)});
  }

  // Gives every task of the stage that runs 'probe' a full copy of 'build'.
  NodeCP replicate(NodeCP build, NodeCP probe) {
    const Partitioning replicated = Partitioning::globalReplicatedTo(
        probe->physicalProperties().globalPartition);
    if (build->physicalProperties().globalPartition.sameClassAs(replicated)) {
      return build;
    }
    return exchange({build, replicated});
  }

  // Repartitions 'input' on 'keys' using 'targetType' (a connector
  // partitioning), so it co-locates with a side already bucketed that way.
  NodeCP partitionTo(
      NodeCP input,
      const ExprVector& keys,
      const connector::PartitionType* targetType) {
    return exchange(
        {input,
         Partitioning::connectorHash(
             PropertyScope::kGlobal, keys, targetType)});
  }

  // Follows single-input nodes down to a scan and returns the bucketing its
  // table affords, or null if the chain forks or ends elsewhere. A rough
  // answer on purpose: it does not check that those nodes preserve
  // partitioning, so it can name a bucketing `groupedRead` would decline to
  // build. Used only to skip building a subtree that could not pair anyway —
  // a wrong yes costs a build that is discarded, a wrong no costs a grouped
  // read, and neither changes results.
  static const connector::PartitionType* leafStorageBucketing(NodeCP node) {
    while (!node->is(NodeType::kScan)) {
      if (node->inputs().size() != 1) {
        return nullptr;
      }
      node = node->inputs()[0];
    }
    return node->as<Scan>()->storageBucketing().partitionType;
  }

  // Describes a side partitioned on join keys.
  struct PartitioningOffer {
    // Input plan providing the partitioning.
    NodeCP node;

    // The input's partitioning expressed in join-key positions.
    JoinPartitioning partitioning;
  };

  // The side itself when already partitioned on some of 'keys', else a grouped
  // read of its table by them; nullopt when neither exists. A repeated join key
  // uses its first position. Two offers match only when both report the same
  // positions, whose key pairs the join equates. Choosing the first of several
  // equal keys can miss an optimization but cannot misalign matching rows.
  std::optional<PartitioningOffer> partitioningOffer(
      NodeCP side,
      const ExprVector& keys) {
    NodeCP node = side->physicalProperties().globalPartition.coLocates(keys)
        ? side
        : groupedRead(side, keys, Alignment::kCoLocated);
    if (node == nullptr) {
      return std::nullopt;
    }
    auto partitioning = JoinPartitioning::from(
        node->physicalProperties().globalPartition, keys);
    if (!partitioning.has_value()) {
      return std::nullopt;
    }
    return PartitioningOffer{node, std::move(*partitioning)};
  }

  // Co-locates a keyed join on an input's existing partitioning. Matching
  // offers are kept. Otherwise, one offer is kept and the other side is moved
  // onto it, preferring connector bucketing over plain hash. Returns false only
  // when neither side is already partitioned or can be read grouped.
  // Updates 'left'/'right' and, where a side is repartitioned to the other's
  // partitioning, 'leftKeys'/'rightKeys': that shuffle needs column keys, so
  // an expression key is computed first and the join reads that column.
  bool coPartitionJoinSides(
      NodeCP& left,
      NodeCP& right,
      ExprVector& leftKeys,
      ExprVector& rightKeys,
      bool canBroadcastBuild) {
    const auto leftOffer = partitioningOffer(left, leftKeys);

    // Building the right side's offer is wasted when its table's bucketing
    // could not meet the left's anyway.
    const auto* rightStorage = leafStorageBucketing(right);
    // Skip only when the right side's table is known not to meet the left's.
    // A null answer means unknown — its subtree is not a single table — and
    // then it must be built and judged on its own partitioning.
    const bool worthBuilding = !leftOffer.has_value() ||
        leftOffer->partitioning.partitionType == nullptr ||
        rightStorage == nullptr ||
        leftOffer->partitioning.partitionType->copartition(*rightStorage) !=
            nullptr;
    const auto rightOffer =
        worthBuilding ? partitioningOffer(right, rightKeys) : std::nullopt;

    // Repartitions one side onto an offer using the corresponding join keys.
    const auto alignTo = [&](NodeCP& side,
                             ExprVector& keys,
                             const PartitioningOffer& offer) {
      const ExprVector shuffleKeys = offer.partitioning.correspondingKeys(keys);
      auto [keyed, columnKeys] = PrecomputeProjections::materializeKeys(
          side, shuffleKeys, builder(), simplifier_);
      side = offer.partitioning.partitionType == nullptr
          ? partition(keyed, columnKeys)
          : partitionTo(keyed, columnKeys, offer.partitioning.partitionType);
    };

    if (leftOffer.has_value() && rightOffer.has_value()) {
      if (leftOffer->partitioning.coPartitionsWith(rightOffer->partitioning)) {
        left = leftOffer->node;
        right = rightOffer->node;
        return true;
      }
    }
    const bool keepLeft = leftOffer.has_value() &&
        (!rightOffer.has_value() ||
         leftOffer->partitioning.partitionType != nullptr ||
         rightOffer->partitioning.partitionType == nullptr);
    if (keepLeft) {
      left = leftOffer->node;
      alignTo(right, rightKeys, *leftOffer);
      return true;
    }
    if (rightOffer.has_value()) {
      if (canBroadcastBuild && broadcastMovesLess(left, right)) {
        return false;
      }
      right = rightOffer->node;
      alignTo(left, leftKeys, *rightOffer);
      return true;
    }
    return false;
  }

  NodeCP arbitrary(NodeCP input) {
    return exchange({input, Partitioning::arbitrary(PropertyScope::kGlobal)});
  }

  NodeCP driverPartition(NodeCP input, const ExprVector& keys) {
    return exchange(
        {input,
         keys.empty() ? Partitioning::gather(PropertyScope::kDriver)
                      : Partitioning::hash(PropertyScope::kDriver, keys)});
  }

  NodeCP driverGatherMerge(
      NodeCP input,
      const ExprVector& orderKeys,
      const OrderTypeVector& orderTypes) {
    return exchange(
        {input,
         Partitioning::gatherMerge(
             PropertyScope::kDriver, orderKeys, orderTypes)});
  }

  // True when rows of 'input' that agree on 'keys' may be on different drivers
  // of a task.
  bool needsDriverExchange(NodeCP input, const ExprVector& keys) const {
    return numDrivers_ > 1 &&
        !input->physicalProperties().coLocates(PropertyScope::kDriver, keys);
  }

  // Co-locates rows on one driver and returns any materialized key columns.
  // Existing placement proofs pass through; empty keys otherwise gather.
  std::pair<NodeCP, ExprVector> ensureDriverCoLocated(
      NodeCP input,
      const ExprVector& keys,
      const ColumnVector& keyAliases = {}) {
    if (!needsDriverExchange(input, keys)) {
      return {input, keys};
    }
    if (keys.empty()) {
      return {driverPartition(input, keys), keys};
    }
    auto [keyed, columnKeys] = PrecomputeProjections::materializeKeys(
        input, keys, builder(), simplifier_, keyAliases);
    return {driverPartition(keyed, columnKeys), columnKeys};
  }

  NodeCP broadcast(NodeCP input) {
    return exchange({input, Partitioning::globalBroadcast()});
  }

  // True when each output row of 'node' derives from one row of the recursive
  // state it reads, so 'node' over a union of state shards is the union of
  // 'node' over each shard.
  static bool isRowLocal(NodeCP node) {
    if (node->requiredStates().empty()) {
      return true;
    }
    switch (node->nodeType()) {
      case NodeType::kWorkingTable:
        return true;
      case NodeType::kFilter:
      case NodeType::kProject:
      case NodeType::kUnnest:
        return isRowLocal(node->inputs()[0]);
      case NodeType::kJoin: {
        const auto* join = node->as<Join>();
        const bool stateOnLeft = !join->left()->requiredStates().empty();
        // A join of two reads of the state combines two of its rows.
        if (stateOnLeft && !join->right()->requiredStates().empty()) {
          return false;
        }
        switch (join->joinType()) {
          case velox::core::JoinType::kInner:
            break;
          case velox::core::JoinType::kLeft:
          case velox::core::JoinType::kLeftSemiFilter:
          case velox::core::JoinType::kLeftSemiProject:
          case velox::core::JoinType::kAnti:
            if (!stateOnLeft) {
              return false;
            }
            break;
          case velox::core::JoinType::kRight:
          case velox::core::JoinType::kRightSemiFilter:
          case velox::core::JoinType::kRightSemiProject:
          case velox::core::JoinType::kRightAnti:
            if (stateOnLeft) {
              return false;
            }
            break;
          default:
            return false;
        }
        return isRowLocal(stateOnLeft ? join->left() : join->right());
      }
      default:
        return false;
    }
  }

  // True when 'input' already produces all rows on one task.
  static bool isGathered(NodeCP input) {
    return input->physicalProperties().globalPartition.is(
        PartitionKind::kGather);
  }

  // True when 'node' runs as independent loops on several tasks: its step is
  // row-local, it has no convergence, and 'anchor', its placed anchor, is not
  // on one task. Independent loops run on the tasks that run the anchor.
  static bool runsIndependentLoops(const FixedPoint& node, NodeCP anchor) {
    return isRowLocal(node.step()) && node.convergence() == nullptr &&
        !isGathered(anchor);
  }

  // True when each task that runs 'input' holds all of its rows: gathered on
  // one task, or replicated on every task. An operator over such an input runs
  // on each of those tasks over all the rows, with no exchange.
  static bool holdsAllRows(NodeCP input) {
    const auto& partition = input->physicalProperties().globalPartition;
    return partition.is(PartitionKind::kGather) ||
        partition.is(PartitionKind::kBroadcast);
  }

  // Ensures all rows reach one task: reuse when 'input' is already gathered,
  // else a remote gather exchange. A no-op at a single worker, where one task
  // already holds all rows.
  NodeCP ensureGathered(NodeCP input) {
    if (numWorkers_ == 1 || holdsAllRows(input)) {
      return input;
    }
    return gather(input);
  }

  // Ensures every group of equal 'keys' is co-located on one task so a grouping
  // / partition / per-key-assertion consumer can run per group on one task:
  // reuse when 'input' already keeps each group on one task or can be read
  // grouped to do so, else a remote hash exchange. Empty 'keys' is one global
  // group, satisfied by a gather. A no-op at a single worker.
  // 'readColumns' are the columns of 'input' the consumer reads, including the
  // columns 'keys' read. An exchange this places carries only those columns.
  // Returns the co-located input and the keys it is co-located on: a shuffle
  // needs column keys, so an expression key is computed into one here, and the
  // consumer reads that column rather than computing the value again.
  // 'keyAliases' names the column each key is projected under; when empty, a
  // computed key gets a fresh name.
  std::pair<NodeCP, ExprVector> ensureCoLocated(
      NodeCP input,
      const ExprVector& keys,
      const PlanObjectSet& readColumns,
      const ColumnVector& keyAliases) {
    auto [placed, needsExchange] = coLocateByGroupedRead(input, keys);
    if (!needsExchange) {
      return {placed, keys};
    }

    if (!keyAliases.empty()) {
      VELOX_CHECK_EQ(keyAliases.size(), keys.size());
    }
    PrecomputeProjections precompute{
        input, builder(), simplifier_, /*projectAllInputs=*/false};
    for (ColumnCP column : input->outputColumns()) {
      if (readColumns.contains(column)) {
        precompute.toColumn(column);
      }
    }

    ExprVector columnKeys;
    columnKeys.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
      columnKeys.push_back(precompute.toColumn(
          keys[i], keyAliases.empty() ? nullptr : keyAliases[i]));
    }

    NodeCP narrowed = std::move(precompute).narrowedNode();
    return {
        keys.empty() ? gather(narrowed) : partition(narrowed, columnKeys),
        std::move(columnKeys)};
  }

  // 'coLocate' below, for a consumer that reads every column of 'input'. A
  // computed key gets a fresh name.
  std::pair<NodeCP, ExprVector> coLocate(
      NodeCP input,
      const ExprVector& keys,
      const std::vector<size_t>& preferredPositions) {
    return coLocate(
        input,
        keys,
        preferredPositions,
        PlanObjectSet::fromObjects(input->outputColumns()),
        /*keyAliases=*/{});
  }

  // Ensures every group of equal 'keys' is on one task and one driver, as
  // 'ensureCoLocated' and then 'ensureDriverCoLocated' do. Where it must move
  // rows, it partitions them on the keys at 'preferredPositions', or on all of
  // them when empty: a partitioning on some of the keys keeps each group
  // together, and a consumer that groups on those keys reuses it. Returns the
  // co-located input and 'keys', each computed into a column where an exchange
  // needed it. 'readColumns' and 'keyAliases' are as for 'ensureCoLocated'.
  std::pair<NodeCP, ExprVector> coLocate(
      NodeCP input,
      const ExprVector& keys,
      const std::vector<size_t>& preferredPositions,
      const PlanObjectSet& readColumns,
      const ColumnVector& keyAliases) {
    std::vector<size_t> positions{preferredPositions};
    if (positions.empty()) {
      positions.resize(keys.size());
      std::iota(positions.begin(), positions.end(), 0);
    }
    ExprVector result{keys};
    // Co-locates the keys at 'positions' with 'place' and records the keys it
    // computed into columns.
    const auto placeAt = [&](const auto& place) {
      auto [placed, placedKeys] = place(
          keysAt(result, positions),
          keyAliases.empty() ? ColumnVector{} : keysAt(keyAliases, positions));
      for (size_t i = 0; i < positions.size(); ++i) {
        result[positions[i]] = placedKeys[i];
      }
      return placed;
    };
    if (needsRemoteExchange(input, keys)) {
      input = placeAt(
          [&](const ExprVector& partitionKeys, const ColumnVector& aliases) {
            return ensureCoLocated(input, partitionKeys, readColumns, aliases);
          });
    } else {
      input = coLocateByGroupedRead(input, keys).first;
    }
    if (needsDriverExchange(input, result)) {
      input = placeAt(
          [&](const ExprVector& partitionKeys, const ColumnVector& aliases) {
            return ensureDriverCoLocated(input, partitionKeys, aliases);
          });
    }
    return {input, std::move(result)};
  }

  // True when 'input' is already sorted on a prefix matching 'keys' and
  // 'orders'.
  static bool hasOrder(
      NodeCP input,
      const ExprVector& keys,
      const OrderTypeVector& orders) {
    if (keys.empty()) {
      return true;
    }
    return std::ranges::any_of(
        input->physicalProperties().driverOrder,
        [&](const DriverOrder& property) {
          if (property.kind != DriverOrderKind::kSorted ||
              property.columns.size() < keys.size()) {
            return false;
          }
          for (size_t i = 0; i < keys.size(); ++i) {
            if (keys[i] != property.columns[i] ||
                orders[i] != property.orders[i]) {
              return false;
            }
          }
          return true;
        });
  }

  // Returns 'node's output columns with the leading input-column prefix
  // replaced by 'newInput's columns, for a node whose output is its input's
  // columns followed by what it appends (Window, TopNRowNumber).
  ColumnVector outputFollowingInput(const Node* node, NodeCP newInput) {
    ColumnVector result{newInput->outputColumns()};
    const auto& oldOutput = node->outputColumns();
    for (size_t i = node->inputs()[0]->outputColumns().size();
         i < oldOutput.size();
         ++i) {
      result.push_back(oldOutput[i]);
    }
    return result;
  }

  NodeCP rewriteAggregate(const Aggregation* node, PhysicalContext& context)
      override {
    PlanSubstitutions moved;
    NodeCP logicalInput =
        SmallRelationExpressions{
            builder(),
            simplifier_,
            estimateProvider_,
            options_.syntacticJoinOrder}
            .rewrite(node->input(), aggregateExpressions(*node), moved);
    const auto* aggregate = moved.empty()
        ? node
        : builder()
              .make<Aggregation>({
                  .input = logicalInput,
                  .groupingKeys =
                      moved.apply(node->groupingKeys(), exprFactory_),
                  .aggregates =
                      moved.apply(node->aggregates(), exprFactory_, builder()),
                  .outputColumns = node->outputColumns(),
                  .step = node->step(),
                  .groupId = node->groupId(),
                  .globalGroupingSets = node->globalGroupingSets(),
              })
              ->as<Aggregation>();
    const std::vector<size_t> preferredPositions =
        preferInput(aggregate, context);
    context.preferredGroupingKeys =
        groupingPreference(aggregate->groupingKeys());
    return distributeAggregate(
        aggregate, rewrite(aggregate->input(), context), preferredPositions);
  }

  // True when co-locating 'keys' across tasks moves rows of 'input': rows that
  // agree on 'keys' may be on different tasks, and reading 'input' grouped
  // would not put them on one.
  bool needsRemoteExchange(NodeCP input, const ExprVector& keys) {
    return numWorkers_ > 1 && needsShuffle(input, keys) &&
        !readsGrouped(input, keys, Alignment::kCoLocated);
  }

  // Returns 'input' read grouped when that co-locates 'keys' across tasks, and
  // whether a remote exchange must still co-locate them.
  std::pair<NodeCP, bool> coLocateByGroupedRead(
      NodeCP input,
      const ExprVector& keys) {
    if (needsRemoteExchange(input, keys)) {
      return {input, true};
    }
    // Reading the input by its storage bucketing co-locates the keys without
    // moving a row, so it beats a shuffle whenever it is available.
    if (numWorkers_ > 1 && needsShuffle(input, keys)) {
      return {GroupedRead::rewrite(input, numWorkers_, builder()), false};
    }
    return {input, false};
  }

  // Distributes 'node' over 'input', its physically planned input. Where it
  // must move rows to bring its groups together, it partitions them on the
  // grouping keys at 'preferredPositions', or on all of them when empty.
  NodeCP distributeAggregate(
      const Aggregation* node,
      NodeCP input,
      const std::vector<size_t>& preferredPositions) {
    const DistinctKeySets keySets{node->groupingKeys(), node->aggregates()};
    // A global () grouping set emits a default row over empty input; a
    // single-stage aggregate must gather (empty keys) so that row is produced
    // once, not once per worker.
    const ExprVector keys = node->globalGroupingSets().empty()
        ? node->groupingKeys()
        : ExprVector{};
    if (keySets.twoLevel() && dedupsFirst(node, input, keys)) {
      return distributeTwoLevel(node, input, preferredPositions);
    }
    // Markers pay off only when the aggregation they mask then splits.
    if (keySets.marked() && shouldSplitAggregate(node) &&
        dedupsFirst(node, input, keys)) {
      return distributeMarked(node, input, keySets, preferredPositions);
    }
    if (isSplittableAggregate(node) && shouldSplitAggregate(node) &&
        mayRepeat(input, node->groupingKeys())) {
      // Remote two-stage: the input must shuffle across workers to co-locate
      // its groups, so the partial reduces rows before that remote exchange.
      bool needsExchange{false};
      std::tie(input, needsExchange) =
          coLocateByGroupedRead(input, node->groupingKeys());
      if (needsExchange) {
        return rewriteAggregateSplit(
            node, input, /*remoteExchange=*/true, preferredPositions);
      }
      // A single stage is safe when input properties already prove each group
      // stays on one driver.
      if (needsDriverExchange(input, node->groupingKeys())) {
        return rewriteAggregateSplit(
            node, input, /*remoteExchange=*/false, preferredPositions);
      }
    }
    // A grouping key is published under `outputColumns`, positionally, and
    // consumers read it by that column. Materializing it under a fresh name
    // would leave them referencing a column the aggregate no longer outputs.
    const ColumnVector keyAliases = prefix(node->outputColumns(), keys.size());
    const PlanObjectSet readColumns =
        PlanObjectSet::columnsOf(aggregateExpressions(*node));
    // A global grouping set gathers across tasks but still partitions drivers
    // on its grouping keys, which happens below.
    auto [coLocatedInput, coLocatedKeys] = keys.empty()
        ? ensureCoLocated(input, keys, readColumns, keyAliases)
        : coLocate(input, keys, preferredPositions, readColumns, keyAliases);
    ExprFactory::ExprSubstitution materialized;
    for (size_t i = 0; i < keys.size(); ++i) {
      if (coLocatedKeys[i] != keys[i]) {
        materialized.emplace(keys[i], coLocatedKeys[i]);
      }
    }
    ExprVector groupingKeys{node->groupingKeys()};
    if (!materialized.empty()) {
      groupingKeys = exprFactory_.replace(groupingKeys, materialized);
    }

    auto [distinctInput, distinctKeys, aggregates] = expandDistinct(
        node,
        coLocatedInput,
        std::move(groupingKeys),
        keySets,
        preferredPositions);
    const ColumnVector groupingAliases =
        prefix(node->outputColumns(), distinctKeys.size());
    std::tie(distinctInput, distinctKeys) =
        ensureDriverCoLocated(distinctInput, distinctKeys, groupingAliases);

    return builder().make<Aggregation>({
        .input = distinctInput,
        .groupingKeys = distinctKeys,
        .aggregates = std::move(aggregates),
        .outputColumns = node->outputColumns(),
        .step = node->step(),
        .groupId = node->groupId(),
        .globalGroupingSets = node->globalGroupingSets(),
    });
  }

  // True when 'node' dedups its DISTINCT aggregates on every driver before it
  // aggregates: bringing each group together over 'input' would move rows, and
  // either a single step would put every row on one task or the groups are too
  // few to occupy the plan's drivers. 'keys' are the keys a single-step 'node'
  // co-locates across tasks. A fixed heuristic, not a cost: an unknown group
  // estimate counts as enough groups.
  bool
  dedupsFirst(const Aggregation* node, NodeCP input, const ExprVector& keys) {
    if (!needsRemoteExchange(input, keys) &&
        !needsDriverExchange(input, node->groupingKeys())) {
      return false;
    }
    // Without keys, or with a global grouping set, a single step puts every
    // row on one task.
    if (node->producesRowOnEmptyInput()) {
      return true;
    }
    const auto& numGroups = estimateProvider_.estimate(node).maxCardinality;
    return numGroups.has_value() &&
        *numGroups < static_cast<float>(numWorkers_ * numDrivers_);
  }

  // Computes the grouping keys of 'node' and every argument, FILTER mask and
  // ORDER BY key its aggregates read into columns over 'input', then lowers
  // its DISTINCT aggregates. 'groupingKeys' are the keys of 'node' as 'input'
  // reads them, and 'keySets' groups its aggregates. When Velox can dedup them
  // natively the aggregates are left as-is. Otherwise each key set gets a
  // `MarkDistinct`, after the rows of each of its tuples are brought to one
  // driver of one task, and its aggregates are rewritten as non-distinct with
  // the marker as their FILTER. Distinct aggregates whose args are all
  // grouping keys are redundant (GROUP BY already dedups) and keep a native
  // distinct flag without a marker.
  //
  // Every position the aggregate reads becomes a column here rather than in a
  // later pass: a grouping key is also part of each MarkDistinct key set, and
  // a Project inserted above the MarkDistinct chain would separate it from the
  // aggregate that reads its markers. Narrowing, so an input column that only
  // fed a lifted expression stops here.
  //
  // Grouping-set lowering already ran in translate, so the group-id column (if
  // any) is one of the grouping keys and dedup is per grouping set.
  //
  // Each key set starts with the grouping keys, so a MarkDistinct that moves
  // rows partitions them on the grouping keys at 'preferredPositions'.
  DistinctExpansion expandDistinct(
      const Aggregation* node,
      NodeCP input,
      ExprVector groupingKeys,
      const DistinctKeySets& keySets,
      const std::vector<size_t>& preferredPositions) {
    PrecomputeProjections precompute{
        input, builder(), simplifier_, /*projectAllInputs=*/false};
    for (size_t i = 0; i < groupingKeys.size(); ++i) {
      groupingKeys[i] =
          precompute.toColumn(groupingKeys[i], node->outputColumns()[i]);
    }
    AggregateCallVector aggregates = precomputeAggregateArgs(
        node->aggregates(), node->step(), precompute, builder());
    NodeCP currentInput = std::move(precompute).node();
    if (keySets.native() || keySets.numKeySets == 0) {
      return {currentInput, std::move(groupingKeys), std::move(aggregates)};
    }

    std::vector<MarkDistinctGroup> groups(keySets.numKeySets);
    folly::F14FastMap<const optimizer::Aggregate*, ColumnCP> aggregateToMarker;

    for (size_t i = 0; i < aggregates.size(); ++i) {
      if (keySets.keySetOf[i] < 0) {
        continue;
      }
      const auto* aggregate = aggregates[i];
      auto& group = groups[keySets.keySetOf[i]];
      if (group.markers.empty()) {
        group.keys = unionColumnArgs(groupingKeys, aggregate->args());
        group.markers.push_back(Column::createBoolean("mark"));
        group.filterToMarker[nullptr] = group.markers.back();
      }

      ExprCP filter = aggregate->condition();
      auto [filterIt, isNewFilter] =
          group.filterToMarker.try_emplace(filter, nullptr);
      if (isNewFilter) {
        group.markers.push_back(Column::createBoolean("mark"));
        filterIt->second = group.markers.back();

        ColumnCP maskColumn = filter->as<Column>();
        VELOX_CHECK_NOT_NULL(
            maskColumn,
            "MarkDistinct mask must be a Column reference; got: {}",
            filter->toString());
        group.masks.push_back(maskColumn);
      }
      aggregateToMarker[aggregate] = filterIt->second;
    }

    // The first key set sits closest to the input.
    for (auto& group : groups) {
      // Each tuple of the keys must reach one driver of one task so it
      // receives exactly one first-row marker.
      std::tie(currentInput, group.keys) =
          coLocate(currentInput, group.keys, preferredPositions);
      ColumnVector outputColumns;
      outputColumns.reserve(
          currentInput->outputColumns().size() + group.markers.size());
      appendAll(outputColumns, currentInput->outputColumns());
      appendAll(outputColumns, group.markers);

      currentInput = builder().make<MarkDistinct>({
          currentInput,
          group.markers,
          group.keys,
          group.masks,
          std::move(outputColumns),
      });
    }

    AggregateCallVector newAggregates;
    newAggregates.reserve(aggregates.size());
    for (const auto* aggregate : aggregates) {
      if (auto it = aggregateToMarker.find(aggregate);
          it != aggregateToMarker.end()) {
        // The marker replaces DISTINCT and any FILTER: it already encodes
        // which rows pass the filter.
        newAggregates.push_back(
            builder().rebuildAggregate(
                aggregate,
                aggregate->args(),
                /*isDistinct=*/false,
                it->second,
                aggregate->orderKeys()));
      } else {
        // Either non-distinct, or distinct whose args are all in
        // `groupingKeys` (per-group dedup is implicit; Velox handles
        // `distinct=true` natively for the trivial case).
        newAggregates.push_back(aggregate);
      }
    }
    return {currentInput, std::move(groupingKeys), std::move(newAggregates)};
  }

  // Plans 'node' with a MarkDistinct per key set of its DISTINCT aggregates
  // over 'input', then the aggregation that reads each marker as a mask,
  // distributed as any aggregation. Both partition on the grouping keys at
  // 'preferredPositions' where they move rows.
  NodeCP distributeMarked(
      const Aggregation* node,
      NodeCP input,
      const DistinctKeySets& keySets,
      const std::vector<size_t>& preferredPositions) {
    auto [markedInput, groupingKeys, aggregates] = expandDistinct(
        node, input, node->groupingKeys(), keySets, preferredPositions);
    const auto* masked =
        builder()
            .make<Aggregation>({
                .input = markedInput,
                .groupingKeys = std::move(groupingKeys),
                .aggregates = std::move(aggregates),
                .outputColumns = node->outputColumns(),
                .groupId = node->groupId(),
                .globalGroupingSets = node->globalGroupingSets(),
            })
            ->as<Aggregation>();
    return distributeAggregate(masked, markedInput, preferredPositions);
  }

  // Plans 'node', whose aggregates are DISTINCT over the same column arguments,
  // as two aggregations over 'input'. The inner groups by the grouping keys and
  // those arguments, so it emits each distinct tuple once. The outer computes
  // the aggregates without DISTINCT over the inner's rows. Only the outer
  // carries the grouping sets: the inner groups by a column argument outside
  // the grouping keys, so it emits no row on empty input. Each is distributed
  // as any aggregation and partitions on the grouping keys at
  // 'preferredPositions' where it moves rows.
  NodeCP distributeTwoLevel(
      const Aggregation* node,
      NodeCP input,
      const std::vector<size_t>& preferredPositions) {
    const auto& groupingKeys = node->groupingKeys();
    const auto& outputColumns = node->outputColumns();
    const ExprVector innerKeys =
        unionColumnArgs(groupingKeys, node->aggregates().front()->args());
    // The inner publishes a column as itself, a computed grouping key as the
    // node's output for it, and a computed argument as a new column.
    ColumnVector innerColumns;
    innerColumns.reserve(innerKeys.size());
    ExprFactory::ExprSubstitution innerColumnOf;
    // Arguments keep literal keys: a lambda or a constant parameter needs them.
    ExprFactory::ExprSubstitution argColumnOf;
    for (size_t i = 0; i < innerKeys.size(); ++i) {
      ExprCP key = innerKeys[i];
      if (key->isColumn()) {
        innerColumns.push_back(key->as<Column>());
        continue;
      }
      ColumnCP column = i < groupingKeys.size()
          ? outputColumns[i]
          : Column::create("__p", key->value());
      innerColumns.push_back(column);
      innerColumnOf.emplace(key, column);
      if (!key->isLiteral()) {
        argColumnOf.emplace(key, column);
      }
    }

    const auto* inner = builder()
                            .make<Aggregation>({
                                .input = node->input(),
                                .groupingKeys = innerKeys,
                                .outputColumns = std::move(innerColumns),
                            })
                            ->as<Aggregation>();

    AggregateCallVector outerAggregates;
    outerAggregates.reserve(node->aggregates().size());
    for (const auto* aggregate : node->aggregates()) {
      outerAggregates.push_back(
          builder().rebuildAggregate(
              aggregate,
              exprFactory_.replace(aggregate->args(), argColumnOf),
              /*isDistinct=*/false,
              /*condition=*/nullptr,
              exprFactory_.replace(aggregate->orderKeys(), argColumnOf)));
    }
    const auto* outer =
        builder()
            .make<Aggregation>({
                .input = inner,
                .groupingKeys =
                    exprFactory_.replace(groupingKeys, innerColumnOf),
                .aggregates = std::move(outerAggregates),
                .outputColumns = outputColumns,
                .groupId = node->groupId(),
                .globalGroupingSets = node->globalGroupingSets(),
            })
            ->as<Aggregation>();
    return distributeAggregate(
        outer,
        distributeAggregate(inner, input, preferredPositions),
        preferredPositions);
  }

  // True when 'node' is a DISTINCT: an aggregate with grouping keys only.
  static bool isDistinct(NodeCP node) {
    if (!node->is(NodeType::kAggregate)) {
      return false;
    }
    const auto* aggregate = node->as<Aggregation>();
    return aggregate->aggregates().empty() &&
        !aggregate->groupingKeys().empty();
  }

  // True when 'node' can two-stage into partial + final, independent of whether
  // the exchange between them is remote (numWorkers > 1) or local (numDrivers >
  // 1) — the caller gates on that. Excluded: a DISTINCT aggregate (a per-task
  // partial under-dedups and the final would over-count); and an ordered
  // aggregate (the partial sees only a task-local order). GROUPING SETS
  // aggregates split like any other — by this point they are already GroupId +
  // a plain aggregate keyed on the group-id column.
  bool isSplittableAggregate(const Aggregation* node) const {
    for (const auto* aggregate : node->aggregates()) {
      if (aggregate->isDistinct() || !aggregate->orderKeys().empty()) {
        return false;
      }
    }
    return true;
  }

  // Returns whether to split 'node' into partial and final steps around the
  // exchange. Without aggregates, the partial step deduplicates the grouping
  // keys. When 'node' has aggregates and none of their partial aggregations
  // reduces its input (see FunctionMetadata::partialAggregationReduces), the
  // partial step adds CPU time and increases memory usage without shrinking the
  // exchange.
  bool shouldSplitAggregate(const Aggregation* node) const {
    if (node->aggregates().empty()) {
      return true;
    }
    for (const auto* aggregate : node->aggregates()) {
      const auto* metadata = aggregate->metadata();
      if (metadata == nullptr || metadata->partialAggregationReduces) {
        return true;
      }
    }
    return false;
  }

  // Returns 'input' with every scan under it read one bucket-group at a time,
  // when that makes the result meet 'alignment' on 'keys'; null otherwise. The
  // subtree is rebuilt only when the answer is yes.
  NodeCP
  groupedRead(NodeCP input, const ExprVector& keys, Alignment alignment) {
    if (!readsGrouped(input, keys, alignment)) {
      return nullptr;
    }
    return GroupedRead::rewrite(input, numWorkers_, builder());
  }

  // True when reading every scan under 'input' one bucket-group at a time makes
  // it meet 'alignment' on 'keys'. Builds no nodes.
  bool readsGrouped(NodeCP input, const ExprVector& keys, Alignment alignment) {
    return numWorkers_ > 1 && !keys.empty() &&
        satisfies(
               GroupedRead::partitioning(input, numWorkers_, builder()),
               keys,
               alignment);
  }

  // True when 'input' is not already arranged so that rows agreeing on 'keys'
  // share a task: a gathered input co-locates any keys; a global aggregate (no
  // keys) needs a gather unless already gathered; otherwise the input's
  // partitioning, or a unique or colocated key set, must keep each group on one
  // task. Callers that can avoid the shuffle by reading the source grouped ask
  // `groupedRead` after this returns true.
  bool needsShuffle(NodeCP input, const ExprVector& keys) const {
    if (holdsAllRows(input)) {
      return false;
    }
    if (keys.empty()) {
      return true;
    }
    return !input->physicalProperties().coLocates(PropertyScope::kGlobal, keys);
  }

  // Lowers an aggregate to partial → exchange → final so the remote shuffle
  // carries the per-task partials (one row per group per task) rather than the
  // whole input. The partial pre-aggregates per task and emits the grouping
  // keys followed by one intermediate accumulator per aggregate; the exchange
  // partitions those partials on the grouping keys at 'preferredPositions', or
  // on all of them when it is empty (gather when there are none — the global
  // case); the final combines them into the result.
  NodeCP rewriteAggregateSplit(
      const Aggregation* node,
      NodeCP input,
      bool remoteExchange,
      const std::vector<size_t>& preferredPositions) {
    const size_t numKeys = node->groupingKeys().size();
    const auto& finalColumns = node->outputColumns();

    // The partial's output reuses the grouping-key columns and adds a fresh
    // intermediate-typed accumulator column per aggregate, positionally aligned
    // (keys first, then one accumulator per aggregate in aggregate order) so
    // the final reads input column 'numKeys + i' as the i-th accumulator.
    ColumnVector partialColumns;
    partialColumns.reserve(finalColumns.size());
    partialColumns.insert(
        partialColumns.end(),
        finalColumns.begin(),
        finalColumns.begin() + numKeys);
    for (size_t i = 0; i < node->aggregates().size(); ++i) {
      ColumnCP finalColumn = finalColumns[numKeys + i];
      partialColumns.push_back(
          Column::create(
              finalColumn->outputName(),
              Value{
                  node->aggregates()[i]->intermediateType(),
                  finalColumn->value().cardinality}));
    }

    // The partial reads the grouping keys and aggregate args, so it takes them
    // as columns like any other operator. Its output column for a key is the
    // final's, which the alias keeps.
    PrecomputeProjections precompute{
        input, builder(), simplifier_, /*projectAllInputs=*/false};
    ExprVector partialKeys;
    partialKeys.reserve(numKeys);
    for (size_t i = 0; i < numKeys; ++i) {
      partialKeys.push_back(
          precompute.toColumn(node->groupingKeys()[i], finalColumns[i]));
    }
    AggregateCallVector partialAggregates = precomputeAggregateArgs(
        node->aggregates(), AggregateStep::kPartial, precompute, builder());
    input = std::move(precompute).node();

    NodeCP partial = builder().make<Aggregation>({
        .input = input,
        .groupingKeys = std::move(partialKeys),
        .aggregates = partialAggregates,
        .outputColumns = std::move(partialColumns),
        .step = AggregateStep::kPartial,
        .groupId = node->groupId(),
        .globalGroupingSets = node->globalGroupingSets(),
    });

    // The final groups the exchanged partials by their output grouping-key
    // columns (the partial already evaluated any compound grouping
    // expression), so its keys are those plain columns, not the original
    // expressions.
    ExprVector finalKeys;
    finalKeys.reserve(numKeys);
    for (size_t i = 0; i < numKeys; ++i) {
      finalKeys.push_back(finalColumns[i]);
    }

    // A FILTER is applied by the partial, and its mask column is not among the
    // partial's outputs, so the final must not carry one.
    AggregateCallVector finalAggregates;
    finalAggregates.reserve(node->aggregates().size());
    for (const auto* aggregate : node->aggregates()) {
      finalAggregates.push_back(
          builder().replaceCondition(aggregate, /*condition=*/nullptr));
    }

    const ExprVector exchangeKeys = keysAt(finalKeys, preferredPositions);
    NodeCP finalInput = !remoteExchange ? partial
        : exchangeKeys.empty()          ? gather(partial)
                                        : partition(partial, exchangeKeys);
    finalInput = ensureDriverCoLocated(finalInput, exchangeKeys).first;

    return builder().make<Aggregation>({
        .input = finalInput,
        .groupingKeys = finalKeys,
        .aggregates = std::move(finalAggregates),
        .outputColumns = finalColumns,
        .step = AggregateStep::kFinal,
        .groupId = node->groupId(),
        .globalGroupingSets = node->globalGroupingSets(),
    });
  }

  // Distributes a window: its input must be co-located on the PARTITION BY
  // keys so each partition is computed on one task (an unpartitioned window
  // gathers to one task). Runs bottom-up, so the input is already physically
  // planned.
  NodeCP rewriteWindow(const Window* node, PhysicalContext& context) override {
    auto [input, partitionKeys] = coLocateInput(node, context);
    if (input == node->input()) {
      return node;
    }
    return builder().make<Window>(
        {input,
         node->functions(),
         partitionKeys,
         node->orderKeys(),
         node->orderTypes(),
         outputFollowingInput(node, input)});
  }

  // Distributes a row numbering: like a window, its input must be co-located
  // on the PARTITION BY keys (gather when none) so each partition is numbered
  // on one task.
  NodeCP rewriteRowNumber(const RowNumber* node, PhysicalContext& context)
      override {
    auto [input, partitionKeys] = coLocateInput(node, context);
    if (input == node->input()) {
      return node;
    }
    return builder().make<RowNumber>(
        {input,
         partitionKeys,
         node->limit(),
         node->rankColumn(),
         outputFollowingInput(node, input)});
  }

  // Distributes a per-partition top-n (row_number / rank): its input must be
  // co-located on the PARTITION BY keys (gather when none). The rows each
  // driver ranks within the limit among its own rows still hold a top-n of the
  // whole partition: for rank and dense_rank, every row within the limit is
  // within it among its driver's rows, and row_number keeps a valid choice of
  // tied rows. So when an exchange co-locates the keys, each driver first drops
  // the rows outside its limit and the node runs as the final step.
  NodeCP rewriteTopNRowNumber(
      const TopNRowNumber* node,
      PhysicalContext& context) override {
    const auto& keys = node->partitionKeys();
    const std::vector<size_t> preferredPositions = preferInput(node, context);
    auto [input, needsExchange] =
        coLocateByGroupedRead(rewrite(node->input(), context), keys);
    if (needsExchange || needsDriverExchange(input, keys)) {
      input = builder().make<TopNRowNumber>(
          {input,
           node->rankFunction(),
           keys,
           node->orderKeys(),
           node->orderTypes(),
           node->limit(),
           /*rankColumn=*/nullptr,
           input->outputColumns(),
           /*partial=*/true});
    }
    auto [coLocated, partitionKeys] = coLocate(input, keys, preferredPositions);
    if (coLocated == node->input()) {
      return node;
    }
    return builder().make<TopNRowNumber>(
        {coLocated,
         node->rankFunction(),
         partitionKeys,
         node->orderKeys(),
         node->orderTypes(),
         node->limit(),
         node->rankColumn(),
         outputFollowingInput(node, coLocated),
         node->partial()});
  }

  // Distributes a global ORDER BY at both scopes. Multiple drivers sort in
  // parallel and merge to one stream per task. Multiple tasks merge those
  // streams globally; an existing driver or task gather skips its merge.
  NodeCP rewriteSort(const Sort* node, PhysicalContext& context) override {
    NodeCP input = rewrite(node->input(), context);
    const bool needsDriverMerge = numDrivers_ > 1 &&
        !input->physicalProperties().coLocates(
            PropertyScope::kDriver, /*keys=*/{});
    NodeCP sorted = !needsDriverMerge && input == node->input()
        ? node
        : builder().make<Sort>(
              {input, node->orderKeys(), node->orderTypes(), needsDriverMerge});
    if (needsDriverMerge) {
      sorted = driverGatherMerge(sorted, node->orderKeys(), node->orderTypes());
    }
    if (numWorkers_ == 1 || holdsAllRows(input)) {
      return sorted;
    }
    return gatherMerge(sorted, node->orderKeys(), node->orderTypes());
  }

  // A vector search places its inputs as a join of its type does. An inner
  // search of vector indexes streams the larger input and holds the smaller.
  NodeCP rewriteVectorSearch(const VectorSearch* node, PhysicalContext& context)
      override {
    VectorSearch::Key key = node->key();
    VELOX_CHECK(key.indexSide == VectorSearch::IndexSide::kBuild);
    key.left = rewrite(node->left(), context);
    key.right = rewrite(node->right(), context);
    if (key.joinType == velox::core::JoinType::kInner &&
        node->searchesIndexes() && isEstimatedSmaller(key.left, key.right)) {
      std::swap(key.left, key.right);
      std::swap(key.leftKeys, key.rightKeys);
      key.indexSide = VectorSearch::IndexSide::kProbe;
    }
    ExprVector noFilter;
    placeJoinInputs(
        key.joinType,
        /*nullAware=*/false,
        noFilter,
        key.left,
        key.right,
        key.leftKeys,
        key.rightKeys);
    // Velox reads the keys as columns.
    std::tie(key.left, key.leftKeys) = PrecomputeProjections::materializeKeys(
        key.left, key.leftKeys, builder(), simplifier_);
    std::tie(key.right, key.rightKeys) = PrecomputeProjections::materializeKeys(
        key.right, key.rightKeys, builder(), simplifier_);
    return builder().make<VectorSearch>(std::move(key));
  }

  // An Unnest outside any join cluster.
  NodeCP rewriteUnnest(const Unnest* node, PhysicalContext& context) override {
    return PhysicalJoin::makeUnnest(
        {rewrite(node->input(), context),
         node->unnestExpressions(),
         node->replicatedColumns(),
         node->unnestColumns(),
         node->ordinalityColumn(),
         node->markerColumn(),
         node->outputColumns()},
        builder(),
        simplifier_);
  }

  // Distributes an EnforceSingleRow (scalar-subquery single-row assertion): it
  // must see all rows on one task to assert the global count, so gather.
  NodeCP rewriteEnforceSingleRow(
      const EnforceSingleRow* node,
      PhysicalContext& context) override {
    NodeCP input = ensureGathered(rewrite(node->input(), context));
    std::tie(input, std::ignore) = ensureDriverCoLocated(input, {});
    if (input == node->input()) {
      return node;
    }
    return builder().make<EnforceSingleRow>({input, node->outputColumns()});
  }

  // The precompute Project passes all input columns through, as Observe's
  // output columns must be columns of its input.
  NodeCP rewriteObserve(const Observe* node, PhysicalContext& context)
      override {
    PrecomputeProjections precompute{
        rewrite(node->input(), context),
        builder(),
        simplifier_,
        /*projectAllInputs=*/true};
    AggregateCallVector aggregates = precomputeAggregateArgs(
        node->aggregates(), AggregateStep::kPartial, precompute, builder());
    NodeCP input = std::move(precompute).node();
    if (input == node->input() && aggregates == node->aggregates()) {
      return node;
    }
    auto key = node->key();
    key.input = input;
    key.aggregates = std::move(aggregates);
    return builder().make<Observe>(std::move(key));
  }

  // EnforceDistinct asserts at most one row per distinct key across all input.
  // A per-task check only sees duplicates that share a task, so the input must
  // be co-located on the distinct keys.
  NodeCP rewriteEnforceDistinct(
      const EnforceDistinct* node,
      PhysicalContext& context) override {
    context.preferredGroupingKeys = groupingPreference(node->distinctKeys());
    auto [input, distinctKeys] = coLocateInput(node, context);
    if (input == node->input()) {
      return node;
    }
    return builder().make<EnforceDistinct>(
        {input, distinctKeys, node->errorMessage()});
  }

  // Distributes a bounded LIMIT at both scopes. Each driver keeps
  // offset+count rows before one exact Limit per task; each task keeps the same
  // bound before the global gather and final exact Limit. An exact Limit runs
  // on one driver, so an unbounded path needs no explicit driver gather.
  //
  // A bounded LIMIT over a DISTINCT whose input does not already co-locate the
  // distinct keys at both scopes is planned by `distributeDistinctLimit`.
  NodeCP rewriteLimit(const Limit* node, PhysicalContext& context) override {
    const auto* distinct =
        isDistinct(node->input()) ? node->input()->as<Aggregation>() : nullptr;
    NodeCP input;
    if (distinct != nullptr) {
      NodeCP distinctInput = rewrite(distinct->input(), context);
      const auto& keys = distinct->groupingKeys();
      const bool taskCoLocated =
          numWorkers_ == 1 || !needsShuffle(distinctInput, keys);
      const bool driverCoLocated = numDrivers_ == 1 ||
          distinctInput->physicalProperties().coLocates(
              PropertyScope::kDriver, keys);
      if (node->isBounded() && !(taskCoLocated && driverCoLocated)) {
        return distributeDistinctLimit(node, distinct, distinctInput);
      }
      input = distributeAggregate(distinct, distinctInput, {});
    } else {
      input = rewrite(node->input(), context);
    }

    const bool needsGlobalGather = numWorkers_ > 1 && !holdsAllRows(input);
    if (needsGlobalGather && !node->isBounded()) {
      return builder().make<Limit>(
          {gather(input), node->offset(), node->count()});
    }

    const int64_t taskOffset = needsGlobalGather ? 0 : node->offset();
    const int64_t taskCount =
        needsGlobalGather ? node->offsetPlusCount() : node->count();
    NodeCP taskLimit;
    if (numDrivers_ > 1 && node->isBounded() &&
        !input->physicalProperties().coLocates(
            PropertyScope::kDriver, /*keys=*/{})) {
      NodeCP partial = builder().make<Limit>(
          {input,
           /*offset=*/0,
           node->offsetPlusCount(),
           /*partial=*/true});
      taskLimit = builder().make<Limit>(
          {driverPartition(partial, {}), taskOffset, taskCount});
    } else {
      taskLimit = builder().make<Limit>({input, taskOffset, taskCount});
    }
    if (!needsGlobalGather) {
      return taskLimit;
    }
    return builder().make<Limit>(
        {gather(taskLimit), node->offset(), node->count()});
  }

  // Plans a bounded LIMIT over 'distinct', a DISTINCT over 'input'. Each driver
  // deduplicates its own rows and keeps the first offset + count keys, so at
  // most that many rows per driver reach one driver, where a single aggregate
  // deduplicates across drivers and tasks before the exact Limit.
  NodeCP distributeDistinctLimit(
      const Limit* node,
      const Aggregation* distinct,
      NodeCP input) {
    const size_t numKeys = distinct->groupingKeys().size();
    const auto& outputColumns = distinct->outputColumns();

    // Both aggregates publish each key under the DISTINCT's output column.
    PrecomputeProjections precompute{
        input, builder(), simplifier_, /*projectAllInputs=*/false};
    ExprVector driverKeys;
    driverKeys.reserve(numKeys);
    for (size_t i = 0; i < numKeys; ++i) {
      driverKeys.push_back(
          precompute.toColumn(distinct->groupingKeys()[i], outputColumns[i]));
    }
    NodeCP result = builder().make<Aggregation>({
        .input = std::move(precompute).node(),
        .groupingKeys = std::move(driverKeys),
        .outputColumns = outputColumns,
        .groupId = distinct->groupId(),
        .globalGroupingSets = distinct->globalGroupingSets(),
    });
    result = builder().make<Limit>(
        {result, /*offset=*/0, node->offsetPlusCount(), /*partial=*/true});
    result = ensureGathered(result);
    std::tie(result, std::ignore) = ensureDriverCoLocated(result, {});

    result = builder().make<Aggregation>({
        .input = result,
        .groupingKeys =
            ExprVector{outputColumns.begin(), outputColumns.begin() + numKeys},
        .outputColumns = outputColumns,
        .groupId = distinct->groupId(),
        .globalGroupingSets = distinct->globalGroupingSets(),
    });
    return builder().make<Limit>({result, node->offset(), node->count()});
  }

  // Distributes a bounded ORDER BY at both scopes. Drivers compute partial
  // TopN and merge to one ordered stream per task. Tasks retain offset+count
  // rows before the global merge, and the final Limit applies offset/count.
  NodeCP rewriteTopN(const TopN* node, PhysicalContext& context) override {
    NodeCP newInput = rewrite(node->input(), context);
    const bool needsGlobalGather = numWorkers_ > 1 && !holdsAllRows(newInput);
    const int64_t taskOffset = needsGlobalGather ? 0 : node->offset();
    const int64_t taskCount =
        needsGlobalGather ? node->offsetPlusCount() : node->count();
    NodeCP localTopN;
    if (numDrivers_ > 1 &&
        !newInput->physicalProperties().coLocates(
            PropertyScope::kDriver, /*keys=*/{})) {
      NodeCP partial = builder().make<TopN>(
          {newInput,
           node->orderKeys(),
           node->orderTypes(),
           /*offset=*/0,
           node->offsetPlusCount(),
           /*partial=*/true});
      localTopN = builder().make<Limit>(
          {driverGatherMerge(partial, node->orderKeys(), node->orderTypes()),
           taskOffset,
           taskCount});
    } else {
      localTopN = builder().make<TopN>(
          {newInput,
           node->orderKeys(),
           node->orderTypes(),
           taskOffset,
           taskCount});
    }
    if (!needsGlobalGather) {
      return localTopN;
    }
    return builder().make<Limit>(
        {gatherMerge(localTopN, node->orderKeys(), node->orderTypes()),
         node->offset(),
         node->count()});
  }

  // Distributes a UNION ALL: at numWorkers>1 isolate each single-task leg
  // (global aggregate, order/limit, Values) behind a remote exchange, so it
  // does not share a fragment with a parallel leg -- which would replicate it
  // across that fragment's tasks. Parallel legs (scans, distincts) stay
  // un-isolated and co-locate in the union fragment, keeping the union parallel
  // rather than funneling every row through one task. Arbitrary partitioning
  // suffices for the isolated legs -- the union only concatenates; a downstream
  // operator that needs a partitioning establishes it on the union's output
  // itself.
  NodeCP rewriteUnionAll(const UnionAll* node, PhysicalContext& context)
      override {
    NodeVector newInputs;
    newInputs.reserve(node->inputs().size());
    bool changed = false;
    for (NodeCP input : node->inputs()) {
      NodeCP newInput = rewrite(input, context);
      changed = changed || newInput != input;
      newInputs.push_back(newInput);
    }

    if (numWorkers_ > 1) {
      // A leg replicated on every worker unions with the others only where
      // they are on every worker too, so the others are broadcast. A loop over
      // a replicated state checks that each broadcast fits.
      if (std::ranges::any_of(newInputs, isReplicated) &&
          !std::ranges::all_of(newInputs, isReplicated)) {
        for (NodeCP& input : newInputs) {
          if (!isReplicated(input)) {
            input = exchange({input, Partitioning::globalBroadcast()});
          }
        }
      }

      // Keep the legs un-shuffled when they co-bucket: the union derives a
      // bucketed partitioning iff every leg is bucketed on leg columns mapping
      // to the same output columns with copartitionable types, and then all
      // legs share one grouped fragment. Otherwise each leg distributes
      // independently (arbitrary / round-robin).
      NodeCP coalesced = builder().make<UnionAll>(
          {newInputs, node->legColumns(), node->outputColumns()});
      const auto& partition = coalesced->physicalProperties().globalPartition;
      // No isolating exchange is needed when the legs co-bucket into one
      // grouped fragment, nor when every leg is single-task (gathered) — then
      // the union itself runs as a single task. See DistributedExecution.md
      // section 1.
      if (partition.is(PartitionKind::kPartitioned) ||
          partition.is(PartitionKind::kGather) ||
          partition.is(PartitionKind::kBroadcast)) {
        return coalesced;
      }

      // Mixed legs. Parallel legs (scans, distincts) co-locate in the union
      // fragment and run in parallel. The single-task (gathered) legs (Values,
      // global aggregate, order/limit) are grouped into one sub-union and
      // isolated behind a single arbitrary exchange, so they run once and feed
      // the parallel union -- rather than sharing the parallel fragment (which
      // would replicate them across its tasks) or each spawning its own
      // fragment.
      NodeVector parallelLegs;
      QGVector<ColumnVector> parallelLegColumns;
      NodeVector singleTaskLegs;
      QGVector<ColumnVector> singleTaskLegColumns;
      for (size_t i = 0; i < newInputs.size(); ++i) {
        if (newInputs[i]->physicalProperties().globalPartition.is(
                PartitionKind::kGather)) {
          singleTaskLegs.push_back(newInputs[i]);
          singleTaskLegColumns.push_back(node->legColumns()[i]);
        } else {
          parallelLegs.push_back(newInputs[i]);
          parallelLegColumns.push_back(node->legColumns()[i]);
        }
      }

      NodeVector unionInputs = std::move(parallelLegs);
      QGVector<ColumnVector> unionLegColumns = std::move(parallelLegColumns);
      if (!singleTaskLegs.empty()) {
        NodeCP grouped;
        ColumnVector groupedColumns;
        if (singleTaskLegs.size() == 1) {
          grouped = singleTaskLegs.front();
          groupedColumns = singleTaskLegColumns.front();
        } else {
          groupedColumns = node->outputColumns();
          grouped = builder().make<UnionAll>(
              {std::move(singleTaskLegs),
               std::move(singleTaskLegColumns),
               node->outputColumns()});
        }
        unionInputs.push_back(arbitrary(grouped));
        unionLegColumns.push_back(std::move(groupedColumns));
      }
      return builder().make<UnionAll>(
          {std::move(unionInputs),
           std::move(unionLegColumns),
           node->outputColumns()});
    }

    if (!changed) {
      return node;
    }
    return builder().make<UnionAll>(
        {std::move(newInputs), node->legColumns(), node->outputColumns()});
  }

  // Describes a DELETE after its target scan handle is final.
  connector::DeleteLayout
  deleteLayout(const TableWrite& write, const Scan& scan, bool exact) {
    const auto& table = *write.table();
    const auto& connectorId = table.connectorId();
    const auto& connectorContext = session_.context();
    VELOX_CHECK_NOT_NULL(
        connectorContext, "Optimizer session requires a context");
    auto metadata = session_.connectorMetadata(connectorId);

    VELOX_CHECK_NOT_NULL(
        scan.scanHandle(),
        "Delete target scan reached physical planning without a handle");

    return metadata->deleteLayout(
        connectorContext->sessionFor(connectorId),
        scan.scanHandle()->readHandle,
        exact);
  }

  // Adds the columns consumed by a DELETE writer and resolves its physical
  // requirements against those columns.
  std::pair<NodeCP, WriterRequirements> prepareDeleteInput(
      NodeCP input,
      const ColumnVector& rowIdColumns,
      const connector::DeleteLayout& deleteLayout) {
    folly::F14FastMap<std::string_view, ColumnCP> rowIdByName;
    folly::F14FastMap<std::string_view, ColumnCP> writerColumnByName;
    ExprVector projections;
    ColumnVector writerColumns;
    const size_t numWriterColumns =
        rowIdColumns.size() + deleteLayout.computedColumns().size();
    projections.reserve(numWriterColumns);
    writerColumns.reserve(numWriterColumns);
    for (ColumnCP column : rowIdColumns) {
      VELOX_CHECK(
          std::ranges::find(input->outputColumns(), column) !=
              input->outputColumns().end(),
          "Delete input does not produce a row-id column: {}",
          column->schemaName());
      rowIdByName.emplace(column->schemaName(), column);
      writerColumnByName.emplace(column->schemaName(), column);
      projections.push_back(column);
      writerColumns.push_back(column);
    }
    VeloxExprImporter exprImporter(builder(), rowIdByName);
    for (const auto& computed : deleteLayout.computedColumns()) {
      VELOX_CHECK(
          !writerColumnByName.contains(computed.name),
          "Computed delete column duplicates a writer column: {}",
          computed.name);
      ExprCP expr = exprImporter.importExpr(computed.expr);
      ColumnCP column = Column::createForSymbol(
          toName(computed.name), Value(toType(computed.expr->type())));
      writerColumnByName.emplace(computed.name, column);
      projections.push_back(expr);
      writerColumns.push_back(column);
    }
    if (writerColumns != input->outputColumns()) {
      input = builder().make<Project>(
          {input, std::move(projections), writerColumns});
    }
    const auto resolveKeys = [&](const std::vector<std::string>& names) {
      ExprVector keys;
      keys.reserve(names.size());
      for (const auto& name : names) {
        const auto it = writerColumnByName.find(name);
        VELOX_CHECK(
            it != writerColumnByName.end(),
            "Delete key is not a column the writer receives: {}",
            name);
        keys.push_back(it->second);
      }
      return keys;
    };

    ExprVector partitionKeys = resolveKeys(deleteLayout.shuffleKeys());
    if (const auto& partitionType = deleteLayout.partitionType()) {
      const auto& keyTypes = partitionType->keyTypes();
      for (size_t i = 0; i < partitionKeys.size(); ++i) {
        VELOX_CHECK(
            partitionKeys[i]->value().type == toType(keyTypes[i]),
            "Delete shuffle key type does not match the partition type: {}",
            deleteLayout.shuffleKeys()[i]);
      }
    }

    return {
        input,
        WriterRequirements{
            .partitionKeys = std::move(partitionKeys),
            .partitionType = deleteLayout.partitionType(),
            .orderKeys = resolveKeys(deleteLayout.sortKeys()),
            .orderTypes = toOrderTypes(deleteLayout.sortOrders()),
        }};
  }

  // Resolves target table columns into INSERT input expressions.
  static ExprVector resolveColumns(
      const TableWrite& write,
      std::span<const connector::Column* const> columns) {
    const auto& schema = write.table()->type();
    ExprVector expressions;
    expressions.reserve(columns.size());
    for (const auto* column : columns) {
      expressions.push_back(
          write.columnExprs().at(schema->getChildIdx(column->name())));
    }
    return expressions;
  }

  // Resolves the target layout's requirements into INSERT input expressions.
  WriterRequirements resolveInsertRequirements(const TableWrite& write) {
    const auto* layout = write.table()->primaryLayout();
    return WriterRequirements{
        .partitionKeys = resolveColumns(write, layout->partitionColumns()),
        .partitionType = layout->partitionType(),
        .orderKeys = {},
        .orderTypes = {},
    };
  }

  // Gives the writers of an INSERT whose layout requires no distribution an
  // exchange of their own, as the 'scaleWriters' option asks.
  NodeCP scaleWriters(NodeCP input, const TableWrite& write) {
    if (options_.scaleWriters == OptimizerOptions::ScaleWriters::kOff ||
        numWorkers_ == 1 || isGathered(input)) {
      return input;
    }

    if (options_.scaleWriters == OptimizerOptions::ScaleWriters::kPartitioned) {
      // TODO: Take the partition columns from the connector once partitions
      // are first class in the connector interface.
      const auto keys = resolveColumns(
          write, write.table()->primaryLayout()->discretePredicateColumns());
      if (spansSeveralPartitions(input, keys)) {
        return writerExchange(
            input, Partitioning::hash(PropertyScope::kGlobal, keys));
      }
    }

    return writerExchange(
        input, Partitioning::arbitrary(PropertyScope::kGlobal));
  }

  NodeCP writerExchange(NodeCP input, Partitioning partitioning) {
    return exchange(
        {.input = input,
         .partitioning = std::move(partitioning),
         .flexibleConsumers = true});
  }

  // True unless 'input' estimates one group on 'keys'. An unknown count may
  // span several. With no keys, the table has one partition.
  bool spansSeveralPartitions(NodeCP input, const ExprVector& keys) {
    if (keys.empty()) {
      return false;
    }
    const auto numGroups = estimateProvider_.estimate(input).numGroups(keys);
    return !numGroups.has_value() || *numGroups > 1;
  }

  // Adds the shared global, driver, and per-writer ordering topology.
  NodeCP applyWriterRequirements(
      NodeCP input,
      const WriterRequirements& requirements) {
    if (!requirements.partitionKeys.empty()) {
      VELOX_CHECK_NOT_NULL(requirements.partitionType);
      const auto* nativeType = requirements.partitionType.get();
      const auto* globalType =
          queryCtx()->scaledPartitionType(nativeType, numWorkers_);
      if (numWorkers_ > 1 &&
          !input->physicalProperties()
               .globalPartition.satisfiesWritePartitioning(
                   requirements.partitionKeys, *globalType)) {
        if (NodeCP grouped = groupedRead(
                input, requirements.partitionKeys, Alignment::kExactKeys)) {
          if (grouped->physicalProperties()
                  .globalPartition.satisfiesWritePartitioning(
                      requirements.partitionKeys, *globalType)) {
            input = grouped;
          }
        }
      }
      if (numWorkers_ > 1 &&
          !input->physicalProperties()
               .globalPartition.satisfiesWritePartitioning(
                   requirements.partitionKeys, *globalType)) {
        input = partitionTo(input, requirements.partitionKeys, globalType);
      }
      if (numDrivers_ > 1 &&
          !input->physicalProperties()
               .driverPartition.satisfiesWritePartitioning(
                   requirements.partitionKeys, *nativeType)) {
        input = exchange(
            {input,
             Partitioning::connectorHash(
                 PropertyScope::kDriver,
                 requirements.partitionKeys,
                 nativeType)});
      }
    }

    if (!requirements.orderKeys.empty() &&
        !hasOrder(input, requirements.orderKeys, requirements.orderTypes)) {
      // Each writer driver consumes its own sorted stream; there is no local
      // merge because combining drivers would violate writer partitioning.
      input = builder().make<Sort>(
          {input,
           requirements.orderKeys,
           requirements.orderTypes,
           /*partial=*/true});
    }
    return input;
  }

  // Rewrites a DELETE after its source has been physically planned.
  NodeCP rewriteDelete(const TableWrite& write, NodeCP input) {
    if (input->is(NodeType::kValues) &&
        input->as<Values>()->cardinality() == 0) {
      if (input == write.input()) {
        return &write;
      }
      return builder().make<TableWrite>(
          {input,
           write.table(),
           write.kind(),
           write.columnExprs(),
           write.rowIdColumns(),
           write.deleteTarget(),
           /*deleteLayout=*/nullptr});
    }

    const ScanCP targetScan =
        TableWrite::findTargetScan(input, write.deleteTarget());
    VELOX_CHECK_NOT_NULL(
        targetScan,
        "A delete reached physical planning without its target scan");
    const bool exact = input == targetScan;
    auto layout = deleteLayout(write, *targetScan, exact);
    ExprVector columnExprs;
    if (!layout.hasWriter()) {
      VELOX_CHECK(
          exact,
          "Connector returned a metadata-only DELETE layout for rows another "
          "operator narrows");
    } else {
      auto [writerInput, requirements] =
          prepareDeleteInput(input, write.rowIdColumns(), layout);
      columnExprs.assign(
          writerInput->outputColumns().begin(),
          writerInput->outputColumns().end());
      input = applyWriterRequirements(writerInput, requirements);
    }

    return builder().make<TableWrite>(
        {input,
         write.table(),
         write.kind(),
         std::move(columnExprs),
         write.rowIdColumns(),
         write.deleteTarget(),
         builder().takeDeleteLayout(std::move(layout))});
  }

  // A CREATE or INSERT into a bucketed/partitioned layout needs each partition
  // on one worker, else workers race to create the same bucket file.
  // Repartition unless the input is already compatibly bucketed or runs on one
  // worker.
  NodeCP rewriteTableWrite(const TableWrite* node, PhysicalContext& context)
      override {
    NodeCP newInput = rewrite(node->input(), context);
    if (node->kind() == connector::WriteKind::kDelete) {
      return rewriteDelete(*node, newInput);
    }

    const auto requirements = resolveInsertRequirements(*node);
    if (requirements.partitionKeys.empty()) {
      newInput = scaleWriters(newInput, *node);
    }
    newInput = applyWriterRequirements(newInput, requirements);
    if (newInput == node->input()) {
      return node;
    }
    return builder().make<TableWrite>(
        {newInput,
         node->table(),
         node->kind(),
         node->columnExprs(),
         node->rowIdColumns(),
         node->deleteTarget(),
         node->deleteLayout()});
  }

 private:
  const OptimizerSession& session_;
  const OptimizerOptions& options_;
  // A per-plan property, not an OptimizerOptions field, so it is held
  // separately.
  const int32_t numWorkers_;
  const int32_t numDrivers_;
  // True when the plan runs on one task.
  const bool oneTask_;
  const QGVector<FixedPoint::InvariantInput>* const loopInputs_;
  const Partitioning statePartitioning_;
  // True when a gather between workers starts a plan that runs on one driver.
  const bool gatherOntoOneDriver_;
  ExprFactory exprFactory_;
  ExprSimplifier& simplifier_;

  // Owned by the caller; the step rewriters share it.
  EstimateProvider& estimateProvider_;

  // Keys stay valid for the query: Builder owns interned nodes.
  folly::F14FastMap<NodeCP, NodeCP> rewrittenNodes_;
};

} // namespace

NodeCP PlanPhysicalPass::run(
    NodeCP root,
    Builder& builder,
    velox::core::ExpressionEvaluator& evaluator,
    EstimateProvider& estimateProvider,
    const OptimizerSession& session,
    const OptimizerOptions& options,
    int32_t numWorkers,
    int32_t numDrivers) {
  VELOX_USER_CHECK_GE(numWorkers, 1, "numWorkers must be at least 1");
  VELOX_USER_CHECK_GE(numDrivers, 1, "numDrivers must be at least 1");

  ExprSimplifier simplifier{builder, evaluator};
  PhysicalPlanRewriter rewriter{
      builder,
      simplifier,
      estimateProvider,
      session,
      options,
      numWorkers,
      numDrivers,
      /*oneTask=*/numWorkers == 1};
  return rewriter.rewrite(root);
}

} // namespace facebook::axiom::optimizer

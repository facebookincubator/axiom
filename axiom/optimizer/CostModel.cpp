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

#include "axiom/optimizer/CostModel.h"
#include "axiom/common/Zip.h"

#include <folly/container/F14Set.h>

#include "axiom/optimizer/Cost.h"
#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/Filters.h"
#include "axiom/optimizer/JoinConstraints.h"
#include "axiom/optimizer/JoinFanout.h"
#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/Schema.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::axiom::optimizer {

namespace {

using optimizer::add;
using optimizer::maxOf;
using optimizer::mul;

using BySetMap = folly::F14FastMap<RelationSet, Estimate>;

// Reads the memoized estimate for a child cover. DPhyp costs children before
// their parents, so a join's child covers are always present when the join is
// costed.
const Estimate& coverEstimate(const RelationSet& cover, const BySetMap& bySet) {
  const auto it = bySet.find(cover);
  VELOX_CHECK(
      it != bySet.end(), "Child cover estimate missing during join costing");
  return it->second;
}

// Merges 'from' into 'into', keeping existing entries. Sources have disjoint
// column-id spaces (a join's two child covers, or an unnest's single input), so
// a collision would only re-insert an equal Value.
void mergeConstraints(const ConstraintMap& from, ConstraintMap& into) {
  for (const auto& [id, value] : from) {
    into.emplace(id, value);
  }
}

// Row count of one endpoint side of an edge: the product of its relations'
// cardinalities. Fixed per relation (leaf estimates), so it is independent of
// join order. Unknown if any relation's cardinality is unknown.
std::optional<float> sideRowCount(
    const RelationSet& side,
    const JoinHypergraph& graph) {
  std::optional<float> rows{1.0f};
  side.forEach(
      [&](int32_t id) { rows = mul(rows, graph.relation(id).cardinality()); });
  return rows;
}

// Selectivity of an inner equi-edge relative to the cross product of its
// operands: leftMatchable * rightMatchable / max(jointNdvLeft, jointNdvRight).
// Each side's matchable fraction is `JoinFanout::matchableFraction`, and its
// joint key NDV is the product of its per-key NDVs capped at the side's rows
// that can match (a side cannot have more distinct key tuples than rows — the
// cap keeps a correlated composite key from being over-counted). The cap is
// taken from the leaf relations' row count, a fixed per-relation value, so a
// cover's cardinality — the product of its operands' cardinalities and its
// internal edges' selectivities — stays independent of the order the edges are
// applied. Key NDVs and null fractions come from `constraints` (the cover's
// refined per-column Values — post-filter, or the derived NDV of an aggregate
// output) with the column's base `value()` as fallback. An unknown key NDV
// makes it unknown; a zero-NDV key makes it 0 (empty join).
//
// `JoinFanout::estimateJoinCardinality` answers the same question for a join
// that is already built, from one joint NDV over all keys capped by the operand
// cardinalities. That form depends on how the cover was split, so it cannot be
// used here.
std::optional<float> innerEdgeSelectivity(
    const JoinEdge& edge,
    const JoinHypergraph& graph,
    const ConstraintMap& constraints) {
  const auto& leftKeys = edge.leftKeys();
  const auto& rightKeys = edge.rightKeys();
  float jointNdvLeft{1};
  float jointNdvRight{1};
  for (auto [leftKey, rightKey] : zip(leftKeys, rightKeys)) {
    const std::optional<float> leftNdv =
        value(constraints, leftKey).cardinality;
    const std::optional<float> rightNdv =
        value(constraints, rightKey).cardinality;
    if (!leftNdv.has_value() || !rightNdv.has_value()) {
      return std::nullopt;
    }
    if (*leftNdv == 0 || *rightNdv == 0) {
      return 0.0f;
    }
    jointNdvLeft *= *leftNdv;
    jointNdvRight *= *rightNdv;
  }
  const float leftMatchable =
      JoinFanout::matchableFraction(leftKeys, edge.nullAsValue(), constraints);
  const float rightMatchable =
      JoinFanout::matchableFraction(rightKeys, edge.nullAsValue(), constraints);
  if (const auto leftRows = sideRowCount(edge.leftEndpoints(), graph)) {
    jointNdvLeft = std::min(jointNdvLeft, *leftRows * leftMatchable);
  }
  if (const auto rightRows = sideRowCount(edge.rightEndpoints(), graph)) {
    jointNdvRight = std::min(jointNdvRight, *rightRows * rightMatchable);
  }
  if (jointNdvLeft == 0 || jointNdvRight == 0) {
    return 0.0f;
  }
  return leftMatchable * rightMatchable / std::max(jointNdvLeft, jointNdvRight);
}

// Applies the selectivities of filter edges that the emitter puts in a
// Filter above an operator. An edge whose selectivity is unknown is left out
// rather than making the cover uncostable: a filter can only reduce, so the
// unfiltered count stays a valid upper bound, whereas an unknown would drop
// every candidate for the cover and leave the join graph unplannable.
std::optional<float> applyFilterEdges(
    std::optional<float> cardinality,
    const std::vector<size_t>& filterEdges,
    const JoinHypergraph& graph,
    const ConstraintMap& constraints) {
  for (size_t index : filterEdges) {
    if (const auto selectivity =
            innerEdgeSelectivity(graph.edges()[index], graph, constraints)) {
      cardinality = mul(cardinality, *selectivity);
    }
  }
  return cardinality;
}

// The conjuncts this join evaluates: for an inner join those the emitter places
// here — within this cover but within neither child's, so no child has applied
// them — and for any other type the edge's own filter. Assigning a conjunct to
// the lowest cover containing it keeps a cover's estimate independent of how
// the cover was split, as the edge selectivities are.
ExprVector appliedConjuncts(const JoinOp& join, const JoinHypergraph& graph) {
  const auto& edge = graph.edges()[join.edgeIndex];
  if (edge.joinType() != velox::core::JoinType::kInner) {
    return ExprVector{edge.filter()};
  }
  ExprVector result;
  for (const auto& conjunct : graph.filterConjuncts()) {
    if (!conjunct.absorbed && conjunct.relations.isSubset(join.cover()) &&
        !conjunct.relations.isSubset(join.left->cover()) &&
        !conjunct.relations.isSubset(join.right->cover())) {
      result.push_back(conjunct.expr);
    }
  }
  return result;
}

// Product of the operand cardinalities and the selectivities of the edges
// crossing the join: its primary edge, plus the key edges of a cyclic cover
// when the primary is inner. This is the inner-join match count, and — for an
// all-inner cover — the cover's output cardinality. Filter edges constrain the
// shaped output instead, so they are applied by the caller after the join type
// has been accounted for.
std::optional<float> innerMatchCardinality(
    const JoinOp& join,
    const JoinHypergraph& graph,
    const ConstraintMap& constraints,
    std::optional<float> leftCardinality,
    std::optional<float> rightCardinality) {
  const auto& edge = graph.edges()[join.edgeIndex];
  std::optional<float> matched = mul(leftCardinality, rightCardinality);
  matched = mul(matched, innerEdgeSelectivity(edge, graph, constraints));
  if (edge.joinType() != velox::core::JoinType::kInner) {
    return matched;
  }
  for (size_t keyEdgeIndex : join.keyEdges) {
    matched = mul(
        matched,
        innerEdgeSelectivity(graph.edges()[keyEdgeIndex], graph, constraints));
  }
  return matched;
}

// Estimated output row width of a subplan covering `cover`: the sum of the byte
// widths (`Value::byteSize`) of `coverOutputColumns`. That set
// already carries one representative per equivalence group equated within the
// cover, so equal columns are counted once — and exactly as the emitter
// materializes them.
float coveredRowBytes(const RelationSet& cover, const JoinHypergraph& graph) {
  float bytes{0};
  graph.coverOutputColumns(cover).forEach<Column>(
      [&](const Column* column) { bytes += column->value().byteSize(); });
  return bytes;
}

// Records the leaf's estimate: its subtree cardinality and post-filter column
// NDVs.
const Estimate& leafEstimate(
    const LeafOp& leaf,
    const JoinHypergraph& graph,
    EstimateProvider& estimateProvider,
    BySetMap& bySet) {
  const RelationSet cover = leaf.cover();
  const auto it = bySet.find(cover);
  if (it != bySet.end()) {
    return it->second;
  }
  const auto* node = graph.relation(leaf.relationId).node();
  return bySet.emplace(cover, estimateProvider.estimate(node)).first->second;
}

// Reading one stored byte from storage and decompressing it, in optimizer cost
// units (~2 GB/s per core of storage read and decompression, 0.5 ns per byte
// where one cost unit is ~50 ns of single-thread wall time).
constexpr float kStoredByteMissCost = 0.01f;

// Returns the table scan at the end of the single-input chain under 'node'.
const Scan* scanBelow(NodeCP node) {
  while (node->inputs().size() == 1 && !node->is(NodeType::kScan)) {
    node = node->onlyInput();
  }
  return node->is(NodeType::kScan) ? node->as<Scan>() : nullptr;
}

// Costs decoding one row of 'scan''s output columns.
float scanRowCost(const Scan& scan) {
  float bytes{0};
  for (const auto* column : scan.outputColumns()) {
    bytes += column->value().byteSize();
  }
  const auto columns = static_cast<float>(scan.outputColumns().size());
  return columns * Costs::kColumnRowCost +
      std::max<float>(0, bytes - 8 * columns) * Costs::kColumnByteCost;
}

Cost leafCost(
    const LeafOp& leaf,
    const JoinHypergraph& graph,
    EstimateProvider& estimateProvider,
    BySetMap& bySet) {
  const auto& estimate = leafEstimate(leaf, graph, estimateProvider, bySet);
  Cost out;
  out.cardinality = estimate.cardinality;
  // A leaf costs its output rows plus the table scan read cost when the
  // connector reports physical read cost, raw input rows, or stored bytes.
  // An unknown cardinality remains an unknown cost.
  out.cost = estimate.cardinality;
  if (const auto* scan = scanBelow(graph.relation(leaf.relationId).node())) {
    const auto* table = scan->baseTable();
    if (const auto readCost = table->readCost) {
      out.cost = add(out.cost, *readCost);
      return out;
    }
    if (const auto bytes = table->numRawInputStoredBytes) {
      if (const auto rawRows = table->numRawInputRows) {
        out.cost =
            add(out.cost, static_cast<float>(*rawRows) * scanRowCost(*scan));
      }
      out.cost =
          add(out.cost,
              static_cast<float>(*bytes) *
                  table->storedBytesMissFraction.value_or(1.0f) *
                  kStoredByteMissCost);
    }
  }
  return out;
}

// Records the estimate for an unnest cover: the input cover's constraints
// pass through (the unnest adds columns but does not change the
// input columns' NDVs) and its cardinality scales by the unnest fanout, then by
// the filters the emitter applies on the expansion: its filter edges and the
// pool conjuncts this cover makes ready that the input cover did not already
// apply. A conjunct of unknown selectivity is skipped for the same reason an
// edge is.
const Estimate& unnestEstimate(
    const UnnestOp& unnest,
    const JoinHypergraph& graph,
    BySetMap& bySet) {
  const RelationSet cover = unnest.cover();
  const auto it = bySet.find(cover);
  if (it != bySet.end()) {
    return it->second;
  }
  const Estimate& input = coverEstimate(unnest.input->cover(), bySet);
  Estimate result;
  mergeConstraints(input.constraints, result.constraints);
  std::optional<float> cardinality = applyFilterEdges(
      mul(input.cardinality, kDefaultUnnestFanout),
      unnest.filterEdges,
      graph,
      result.constraints);
  ExprVector conjuncts;
  for (const auto& conjunct : graph.filterConjuncts()) {
    if (!conjunct.absorbed && conjunct.relations.isSubset(cover) &&
        !conjunct.relations.isSubset(unnest.input->cover())) {
      conjuncts.push_back(conjunct.expr);
    }
  }
  if (!conjuncts.empty()) {
    if (const auto selectivity = optimizer::conjunctsSelectivity(
            result.constraints,
            std::span<const ExprCP>{conjuncts.data(), conjuncts.size()},
            /*updateConstraints=*/true)) {
      cardinality = mul(cardinality, selectivity->trueFraction);
    }
  }
  result.cardinality = maxOf(1.0f, cardinality);
  return bySet.emplace(cover, std::move(result)).first->second;
}

// Cost for expanding a plan by an Unnest relation; cardinality scales by the
// unnest fanout.
Cost unnestCost(
    const UnnestOp& unnest,
    const JoinHypergraph& graph,
    BySetMap& bySet) {
  using optimizer::Costs;
  const std::optional<float> inputCardinality = unnest.input->cost.cardinality;
  const float rowBytes = coveredRowBytes(unnest.cover(), graph);
  Cost out;
  out.cardinality = unnestEstimate(unnest, graph, bySet).cardinality;
  // The per-row cost depends on the output cardinality; when that is unknown
  // the whole cost is unknown (propagated, not fabricated).
  const std::optional<float> perRowCost = out.cardinality.has_value()
      ? std::optional<float>{Costs::hashRowCost(*out.cardinality, rowBytes)}
      : std::nullopt;
  out.cost =
      add(add(unnest.input->cost.cost, mul(inputCardinality, perRowCost)),
          mul(out.cardinality, perRowCost));
  return out;
}

// Records the output cardinality for an equi-join cover. For an inner cover
// this is the product of the operand cardinalities and the crossing edges'
// selectivities, which is the same regardless of the order the joins are
// applied. For outer/semi/anti the per-join-type formula is applied to the
// preserved side.
//
// TODO: For covers of three or more relations whose join is outer/semi/anti,
// the preserved side and the "last" edge depend on how the candidate splits the
// cover, so the estimate is not yet independent of that split; computing it
// from a fixed decomposition of the cover would remove the dependence.
const Estimate&
joinEstimate(const JoinOp& join, const JoinHypergraph& graph, BySetMap& bySet) {
  const RelationSet cover = join.cover();
  const auto it = bySet.find(cover);
  if (it != bySet.end()) {
    return it->second;
  }
  const Estimate& left = coverEstimate(join.left->cover(), bySet);
  const Estimate& right = coverEstimate(join.right->cover(), bySet);
  const auto& edge = graph.edges()[join.edgeIndex];

  Estimate result;
  // Combine the child covers' refined constraints so a join key that is an
  // aggregate output (or a post-filter column) is costed from its derived NDV
  // rather than the unknown base value.
  mergeConstraints(left.constraints, result.constraints);
  mergeConstraints(right.constraints, result.constraints);

  const std::optional<float> matched = innerMatchCardinality(
      join, graph, result.constraints, left.cardinality, right.cardinality);
  // Operands are passed in the edge's orientation, which `outputCardinality`
  // requires for kAnti: a reversed antijoin swaps them but has no flipped type.
  const bool edgeLeftIsPhysicalLeft =
      edge.leftEligibility().isSubset(join.left->cover());
  std::optional<float> cardinality = JoinFanout::outputCardinality(
      edge.joinType(),
      edgeLeftIsPhysicalLeft ? left.cardinality : right.cardinality,
      edgeLeftIsPhysicalLeft ? right.cardinality : left.cardinality,
      matched,
      appliedConjuncts(join, graph),
      result.constraints);
  // Filter edges run above the join, so they reduce what the join
  // type shaped — including null-padded rows, which fail an equality on the
  // padded side.
  cardinality = applyFilterEdges(
      cardinality, join.filterEdges, graph, result.constraints);
  result.cardinality = maxOf(1.0f, cardinality);
  JoinConstraints::refineInnerKeys(
      edge.joinType(), edge.leftKeys(), edge.rightKeys(), result.constraints);
  return bySet.emplace(cover, std::move(result)).first->second;
}

Cost hashJoinCost(
    const JoinOp& join,
    const JoinHypergraph& graph,
    BySetMap& bySet) {
  using optimizer::Costs;
  const auto& edge = graph.edges()[join.edgeIndex];

  // A join may apply several inner edges at once (cyclic join graph). DPhyp has
  // already dropped edges made redundant by transitive equality, so every
  // remaining edge restricts further. Collect all equi-key pairs, oriented to
  // the physical left/right subplans so the joint-NDV cap uses the matching
  // side cardinality.
  ExprVector leftKeys;
  ExprVector rightKeys;
  const auto addEdgeKeys = [&](const JoinEdge& edgeToAdd) {
    const bool leftIsLeft =
        edgeToAdd.leftEligibility().isSubset(join.left->cover());
    const auto& edgeLeftKeys =
        leftIsLeft ? edgeToAdd.leftKeys() : edgeToAdd.rightKeys();
    const auto& edgeRightKeys =
        leftIsLeft ? edgeToAdd.rightKeys() : edgeToAdd.leftKeys();
    leftKeys.insert(leftKeys.end(), edgeLeftKeys.begin(), edgeLeftKeys.end());
    rightKeys.insert(
        rightKeys.end(), edgeRightKeys.begin(), edgeRightKeys.end());
  };
  addEdgeKeys(edge);
  for (size_t keyEdgeIndex : join.keyEdges) {
    addEdgeKeys(graph.edges()[keyEdgeIndex]);
  }

  // Pure non-equi edges have no keys; treat them as if they had one
  // so the per-key cost terms still contribute.
  const auto numKeys = static_cast<float>(std::max<size_t>(1, leftKeys.size()));
  // Build-side (right) output row width.
  const float rowBytes = coveredRowBytes(join.right->cover(), graph);
  const std::optional<float> leftCard = join.left->cost.cardinality;
  const std::optional<float> rightCard = join.right->cost.cardinality;

  Cost out;
  out.cardinality = joinEstimate(join, graph, bySet).cardinality;

  // Per-row hash-build and probe cost formulas. Each term that
  // reads a cardinality is unknown when that cardinality is unknown.
  if (!rightCard.has_value()) {
    // Build and probe unit costs both depend on the right (build) side; an
    // unknown build cardinality makes the join cost unknown.
    out.cost = std::nullopt;
    return out;
  }
  const float buildUnitCost = Costs::hashBuildCost(*rightCard, rowBytes) +
      numKeys * 2 * Costs::kHashColumnCost + numKeys * Costs::kKeyCompareCost;
  // The probe key-compare term scales by min(1, output cardinality); when the
  // output cardinality is unknown that term — and so the probe unit cost — is
  // unknown.
  const std::optional<float> probeUnitCost = out.cardinality.has_value()
      ? std::optional<
            float>{Costs::hashTableCost(*rightCard) + numKeys * Costs::kHashColumnCost + numKeys * Costs::kKeyCompareCost * std::min<float>(1, *out.cardinality)}
      : std::nullopt;
  const float rowUnitCost = Costs::hashRowCost(*rightCard, rowBytes);

  // Left-to-right association matches the original flat sum bit-for-bit when
  // every term is known, so build-side selection is unchanged in that case.
  out.cost =
      add(add(add(add(join.left->cost.cost, join.right->cost.cost),
                  mul(*rightCard, buildUnitCost)),
              mul(leftCard, probeUnitCost)),
          mul(out.cardinality, rowUnitCost));
  return out;
}

// The columns of a key-shipping join's probe, the state read that
// 'keyPositions' and 'returnPosition' index.
const ColumnVector& keyShippingProbeColumns(
    const KeyShippingJoinOp& join,
    const JoinHypergraph& graph) {
  return graph.relation(join.left->as<LeafOp>()->relationId)
      .node()
      ->outputColumns();
}

// The requests a key-shipping join sends: the probe's distinct join keys on
// each of its tasks. A task holds at most all of the probe's distinct keys and
// at most all of its rows, so the total is at most the smaller of the probe's
// rows and its tasks times its distinct keys. The probe's rows bound it when
// the key's NDV is unknown.
std::optional<float> keyShippingRequests(
    const KeyShippingJoinOp& join,
    const JoinHypergraph& graph,
    const BySetMap& bySet) {
  const std::optional<float> probeRows = join.left->cost.cardinality;
  const Estimate& probe = coverEstimate(join.left->cover(), bySet);
  const ColumnVector& probeColumns = keyShippingProbeColumns(join, graph);
  std::optional<float> keyNdv = 1.0f;
  for (uint32_t position : join.keyPositions) {
    keyNdv = mul(
        keyNdv, value(probe.constraints, probeColumns[position]).cardinality);
  }
  if (!keyNdv.has_value()) {
    return probeRows;
  }
  return minOf(probeRows, *keyNdv * static_cast<float>(join.numProbeTasks));
}

// The build rows that match each request: the build side's rows per distinct
// join key, or 1 when its key's NDV is unknown.
float keyShippingFanout(const KeyShippingJoinOp& join, const BySetMap& bySet) {
  const std::optional<float> buildRows = join.right->cost.cardinality;
  const Estimate& build = coverEstimate(join.right->cover(), bySet);
  std::optional<float> keyNdv = 1.0f;
  for (ExprCP key : join.buildKeys) {
    keyNdv = mul(keyNdv, value(build.constraints, key).cardinality);
  }
  if (!buildRows.has_value() || !keyNdv.has_value() || *keyNdv < 1) {
    return 1;
  }
  return std::max(1.0f, *buildRows / *keyNdv);
}

// A key-shipping join costs its join with the replies, plus a second read of
// the probe, the aggregation that groups it into requests within each task,
// the requests' exchange and lookups in the build side, and the replies'
// exchange. The join is costed with the build side as its build, which counts
// the hash table the build side's owner builds once and overcounts the one
// over the replies, which is smaller.
Cost keyShippingJoinCost(
    const KeyShippingJoinOp& join,
    const JoinHypergraph& graph,
    BySetMap& bySet) {
  using optimizer::Costs;
  Cost out = hashJoinCost(join, graph, bySet);
  // A request carries the join keys, which have the build keys' types, and
  // the return key. A reply carries a build row and the return key.
  const float returnBytes =
      keyShippingProbeColumns(join, graph)[join.returnPosition]
          ->value()
          .byteSize();

  const float requestBytes = byteSize(join.buildKeys) + returnBytes;

  const auto numKeys = static_cast<float>(join.keyPositions.size());
  const float replyBytes =
      coveredRowBytes(join.right->cover(), graph) + returnBytes;

  const float groupCost = (numKeys + 1) * Costs::kHashColumnCost;
  const float perRequest = requestBytes * Costs::kByteShuffleCost +
      numKeys * Costs::kHashColumnCost +
      keyShippingFanout(join, bySet) * replyBytes * Costs::kByteShuffleCost;
  out.cost =
      add(add(add(out.cost, join.left->cost.cost),
              mul(join.left->cost.cardinality, groupCost)),
          mul(keyShippingRequests(join, graph, bySet), perRequest));
  return out;
}

} // namespace

std::optional<float> DefaultCostModel::shuffleCost(
    MemoOpCP op,
    const JoinHypergraph& graph) const {
  return mul(
      op->cost.cardinality,
      coveredRowBytes(op->cover(), graph) * Costs::kByteShuffleCost);
}

std::optional<float> DefaultCostModel::broadcastCost(
    MemoOpCP op,
    const JoinHypergraph& graph,
    int32_t numWorkers) const {
  return mul(shuffleCost(op, graph), static_cast<float>(numWorkers));
}

std::optional<float> DefaultCostModel::groupingCost(
    MemoOpCP op,
    const ExprVector& groupingKeys,
    const ExprVector& preGroupedKeys) const {
  const Estimate& estimate = coverEstimate(op->cover(), bySet_);
  if (!estimate.cardinality.has_value()) {
    return std::nullopt;
  }

  const float rows = *estimate.cardinality;
  const auto numKeys = static_cast<float>(groupingKeys.size());
  if (preGroupedKeys.size() == groupingKeys.size()) {
    return rows * numKeys * Costs::kKeyCompareCost;
  }

  const std::optional<float> runs = estimate.numGroups(preGroupedKeys);
  const float numGroups =
      estimate.numGroups(groupingKeys).value_or(runs.value_or(1.0f));
  const float numRuns = runs.value_or(numGroups);
  const float groupsPerRun =
      std::max(1.0f, numGroups / std::max(1.0f, numRuns));
  const auto rowBytes =
      static_cast<int32_t>(Costs::kHashRowBytes + byteSize(groupingKeys));
  const float perRowCost =
      numKeys * (Costs::kHashColumnCost + Costs::kKeyCompareCost) +
      Costs::hashTableCost(groupsPerRun) +
      Costs::hashRowCost(groupsPerRun, rowBytes);
  return rows * perRowCost +
      numGroups * Costs::hashBuildCost(groupsPerRun, rowBytes);
}

std::optional<float> CostModel::broadcastSizeIfFits(
    std::optional<float> cardinality,
    float rowBytes,
    int64_t limitBytes) {
  if (limitBytes <= 0 || !cardinality.has_value()) {
    return std::nullopt;
  }
  const float size = *cardinality * std::max<float>(1, rowBytes);
  if (size > limitBytes) {
    return std::nullopt;
  }
  return size;
}

std::optional<float> CostModel::broadcastSizeIfFits(
    MemoOpCP op,
    const JoinHypergraph& graph,
    int64_t limitBytes) {
  return broadcastSizeIfFits(
      op->cost.cardinality, coveredRowBytes(op->cover(), graph), limitBytes);
}

DefaultCostModel::DefaultCostModel(EstimateProvider& estimateProvider)
    : estimateProvider_{estimateProvider} {}

Cost DefaultCostModel::cost(MemoOpCP op, const JoinHypergraph& graph) const {
  switch (op->kind()) {
    case MemoOpKind::kLeaf:
      return leafCost(*op->as<LeafOp>(), graph, estimateProvider_, bySet_);
    case MemoOpKind::kJoin:
      return hashJoinCost(*op->as<JoinOp>(), graph, bySet_);
    case MemoOpKind::kUnnest:
      return unnestCost(*op->as<UnnestOp>(), graph, bySet_);
    case MemoOpKind::kKeyShippingJoin:
      return keyShippingJoinCost(*op->as<KeyShippingJoinOp>(), graph, bySet_);
    case MemoOpKind::kExchange:
      VELOX_UNREACHABLE("ExchangeOp cost is set at construction");
  }
  VELOX_UNREACHABLE();
}

} // namespace facebook::axiom::optimizer

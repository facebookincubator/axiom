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

#include "axiom/optimizer/JoinTreeEmitter.h"

#include <algorithm>
#include <optional>

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/EstimateMath.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/GroupedRead.h"
#include "axiom/optimizer/PhysicalJoin.h"
#include "axiom/optimizer/PrecomputeProjections.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::axiom::optimizer {

namespace {

// Appends the columns of `side` that a node over `cover` emits: those `needed`
// demands, plus any column outside `coverColumns` (e.g. a semijoin mark
// synthesized below). Demand never names such a column, so it is always kept.
void appendNarrowed(
    ColumnVector& columns,
    NodeCP side,
    const PlanObjectSet& needed,
    const PlanObjectSet& coverColumns) {
  for (ColumnCP column : side->outputColumns()) {
    if (!coverColumns.contains(column) || needed.contains(column)) {
      columns.push_back(column);
    }
  }
}

// An intermediate join emits the columns a consumer above `cover` demands —
// `graph.coverOutputColumns(cover)`, which collapses each within-cover
// equi-group to one representative — exactly the set the cost model charges
// for, so the executed plan matches its estimated width. The one exception is
// a join carrying filter edges, which keeps both columns of each so the
// filter above it can read them. Left-then-right order is preserved.
ColumnVector coverNarrowedColumns(
    const JoinHypergraph& graph,
    const RelationSet& cover,
    NodeCP left,
    NodeCP right) {
  const PlanObjectSet needed = graph.coverOutputColumns(cover);
  const PlanObjectSet coverColumns = graph.coverColumns(cover);
  ColumnVector columns;
  appendNarrowed(columns, left, needed, coverColumns);
  appendNarrowed(columns, right, needed, coverColumns);
  return columns;
}

// Adds fresh outputs at the join boundary that defines their values. `sources`
// holds the child column each edge output reads.
ColumnVector joinOutputColumns(
    const JoinOp* join,
    const JoinHypergraph& graph,
    NodeCP left,
    NodeCP right,
    const ColumnVector& sources) {
  ColumnVector columns =
      coverNarrowedColumns(graph, join->cover(), left, right);
  const PlanObjectSet needed = graph.coverOutputColumns(join->cover());
  const auto& edge = graph.edges()[join->edgeIndex];
  for (size_t i = 0; i < edge.outputColumns().size(); ++i) {
    ColumnCP output = edge.outputColumns()[i];
    if (!needed.contains(output) ||
        std::ranges::find(columns, output) != columns.end()) {
      continue;
    }
    const auto source = std::ranges::find(columns, sources[i]);
    if (source == columns.end()) {
      columns.push_back(output);
    } else {
      *source = output;
    }
  }
  return columns;
}

// Returns the index of each not-yet-placed conjunct whose required relations
// are a subset of `cover`.
std::vector<size_t> readyConjuncts(
    const JoinHypergraph& graph,
    const RelationSet& cover,
    const std::vector<bool>& fired) {
  std::vector<size_t> ready;
  const auto& conjuncts = graph.filterConjuncts();
  for (size_t i = 0; i < conjuncts.size(); ++i) {
    if (!fired[i] && conjuncts[i].relations.isSubset(cover)) {
      ready.push_back(i);
    }
  }
  return ready;
}

// True when a pending conjunct is ready over the union of `lhs` and `rhs` and
// over neither alone, so joining the two places it.
bool connects(
    const JoinHypergraph& graph,
    const RelationSet& lhs,
    const RelationSet& rhs,
    const std::vector<bool>& fired) {
  RelationSet both = lhs;
  both.unionSet(rhs);
  const auto lhsReady = readyConjuncts(graph, lhs, fired);
  const auto rhsReady = readyConjuncts(graph, rhs, fired);
  return std::ranges::any_of(readyConjuncts(graph, both, fired), [&](size_t i) {
    return std::ranges::find(lhsReady, i) == lhsReady.end() &&
        std::ranges::find(rhsReady, i) == rhsReady.end();
  });
}

// Returns the conjuncts ready at `cover` and marks them in `fired`.
ExprVector takeReadyConjuncts(
    const JoinHypergraph& graph,
    RelationSet cover,
    std::vector<bool>& fired) {
  ExprVector ready;
  for (size_t i : readyConjuncts(graph, cover, fired)) {
    ready.push_back(graph.filterConjuncts()[i].expr);
    fired[i] = true;
  }
  return ready;
}

struct EmitState {
  EmitState(
      const JoinHypergraph& graph,
      Builder& builder,
      ExprSimplifier& simplifier,
      int32_t numWorkers,
      bool oneDriverPerTask,
      JoinTreeEmitter::JoinFactory joinFactory)
      : graph{graph},
        builder{builder},
        simplifier{simplifier},
        numWorkers{numWorkers},
        oneDriverPerTask{oneDriverPerTask},
        joinFactory{joinFactory},
        exprs{builder},
        fired(graph.filterConjuncts().size(), false) {}

  const JoinHypergraph& graph;
  Builder& builder;
  ExprSimplifier& simplifier;
  const int32_t numWorkers;
  const bool oneDriverPerTask;
  JoinTreeEmitter::JoinFactory joinFactory;
  ExprFactory exprs;
  std::vector<bool> fired;
};

NodeCP emitOp(MemoOpCP op, EmitState& state);

// A join's children each emit one representative per equivalence group, so a
// column equated and collapsed in a child is gone from that child's output.
// `mergedChildReps` maps every such column to the surviving representative
// across both child covers.
folly::F14FastMap<ColumnCP, ColumnCP> mergedChildReps(
    const JoinOp* join,
    EmitState& state) {
  auto reps = state.graph.coverColumnReps(join->left->cover());
  auto right = state.graph.coverColumnReps(join->right->cover());
  reps.insert(right.begin(), right.end());
  return reps;
}

// The collapsed entries of `reps` as a substitution, so an expression
// referencing a collapsed column is rewritten to the survivor present in the
// child's output.
ExprFactory::ExprSubstitution collapsedColumns(
    const folly::F14FastMap<ColumnCP, ColumnCP>& reps) {
  ExprFactory::ExprSubstitution substitution;
  for (const auto& [column, rep] : reps) {
    if (rep != column) {
      substitution.emplace(column, rep);
    }
  }
  return substitution;
}

ExprVector rewrite(
    const ExprVector& exprs,
    const ExprFactory::ExprSubstitution& substitution,
    EmitState& state) {
  if (substitution.empty()) {
    return exprs;
  }
  return state.exprs.replace(exprs, substitution);
}

// How a node over a cover reads defined columns. The node outputs the cover's
// `coverOutputColumns`. In one Project above itself, it computes each of them
// that is a defined column no input outputs. An expression placed below that
// Project reads the column's definition. One placed above reads the column.
struct DefinedColumnReads {
  // Rewrites an expression placed below the Project: a column a child
  // collapsed reads as its representative, and a defined column no input
  // outputs reads as its expression.
  ExprFactory::ExprSubstitution belowProject;
  // Rewrites an expression placed above the Project. Same as `belowProject`,
  // except that a column the Project computes reads as itself.
  ExprFactory::ExprSubstitution aboveProject;
  // The defined columns the Project computes.
  ColumnVector columns;
  // The definition of each of `columns`, over what the node outputs below the
  // Project.
  ExprVector definitions;
  // The columns `definitions` read. The node outputs them below the Project.
  PlanObjectSet readColumns;
};

// Returns how a node over `cover` reads defined columns. `collapsed` maps each
// column the inputs collapsed to its representative. `inputColumns` are the
// columns the inputs output.
DefinedColumnReads definedColumnReads(
    const RelationSet& cover,
    ExprFactory::ExprSubstitution collapsed,
    const PlanObjectSet& inputColumns,
    EmitState& state) {
  const PlanObjectSet needed = state.graph.coverOutputColumns(cover);
  DefinedColumnReads reads{.belowProject = std::move(collapsed)};
  for (const auto& defined : state.graph.definedColumns()) {
    if (!defined.relations.isSubset(cover) ||
        inputColumns.contains(defined.column)) {
      continue;
    }
    ExprCP expr = reads.belowProject
                      .try_emplace(
                          defined.column,
                          state.exprs.replace(defined.expr, reads.belowProject))
                      .first->second;
    if (needed.contains(defined.column)) {
      reads.columns.push_back(defined.column);
      reads.definitions.push_back(expr);
      reads.readColumns.unionColumns(expr);
    }
  }
  reads.aboveProject = reads.belowProject;
  for (ColumnCP column : reads.columns) {
    reads.aboveProject.erase(column);
  }
  return reads;
}

// Wraps `node` in the Project that computes `reads.columns` and keeps the
// columns of `node` that `needed` contains.
NodeCP projectDefined(
    NodeCP node,
    const DefinedColumnReads& reads,
    const PlanObjectSet& needed,
    EmitState& state) {
  if (reads.columns.empty()) {
    return node;
  }
  PrecomputeProjections project{
      node, state.builder, state.simplifier, /*projectAllInputs=*/false};
  for (ColumnCP column : node->outputColumns()) {
    if (needed.contains(column)) {
      project.toColumn(column);
    }
  }
  for (size_t i = 0; i < reads.columns.size(); ++i) {
    project.toColumn(reads.definitions[i], reads.columns[i]);
  }
  return std::move(project).narrowedNode();
}

// True when an equivalence collapse replaced one of `targets` by a
// representative, so the emitting node cannot carry the target name itself.
bool hasCollapsedTarget(
    const folly::F14FastMap<ColumnCP, ColumnCP>& reps,
    const ColumnVector& targets) {
  for (ColumnCP target : targets) {
    const auto it = reps.find(target);
    if (it != reps.end() && it->second != target) {
      return true;
    }
  }
  return false;
}

// Wraps `node` in a Project that re-materializes each target name from its
// representative, restoring the demanded output schema and order.
NodeCP restoreTargets(
    NodeCP node,
    const folly::F14FastMap<ColumnCP, ColumnCP>& reps,
    const ColumnVector& targets,
    EmitState& state) {
  ExprVector exprs;
  exprs.reserve(targets.size());
  for (ColumnCP target : targets) {
    const auto it = reps.find(target);
    exprs.push_back(it != reps.end() ? it->second : target);
  }
  return state.builder.make<Project>(
      {node, std::move(exprs), ColumnVector{targets}});
}

// Returns the equalities evaluated by a Filter above an operator. Equality is
// symmetric, so the edges'
// orientation does not matter here. Inner edges carry no filter (`JoinEdge`
// enforces that), so the keys are the whole predicate.
ExprVector filterEdgeEqualities(
    const std::vector<size_t>& filterEdges,
    const ExprFactory::ExprSubstitution& substitution,
    EmitState& state) {
  ExprVector predicates;
  for (size_t index : filterEdges) {
    const auto& edge = state.graph.edges()[index];
    const auto& leftKeys = edge.leftKeys();
    const auto& rightKeys = edge.rightKeys();
    VELOX_CHECK_EQ(leftKeys.size(), rightKeys.size());
    for (size_t i = 0; i < leftKeys.size(); ++i) {
      predicates.push_back(state.exprs.makeEq(leftKeys[i], rightKeys[i]));
    }
  }
  return rewrite(predicates, substitution, state);
}

void checkAllConjunctsPlaced(const EmitState& state) {
  const size_t unplaced =
      std::count(state.fired.begin(), state.fired.end(), false);
  VELOX_CHECK_EQ(
      unplaced,
      0,
      "Filter conjuncts were not all placed; required relations exceed the emitted cover");
}

void checkRootOutput(NodeCP root, const ColumnVector& expected) {
  VELOX_CHECK(
      std::ranges::equal(root->outputColumns(), expected),
      "Emitted join tree must preserve root output columns");
}

NodeCP leafNode(const LeafOp* leaf, EmitState& state) {
  NodeCP node = state.graph.relation(leaf->relationId).node();
  // An Unnest leaf includes its complete, physically planned input subtree.
  if (node->is(NodeType::kUnnest)) {
    const auto* unnest = node->as<Unnest>();
    return PhysicalJoin::makeUnnest(
        {unnest->input(),
         unnest->unnestExpressions(),
         unnest->replicatedColumns(),
         unnest->unnestColumns(),
         unnest->ordinalityColumn(),
         unnest->markerColumn(),
         unnest->outputColumns()},
        state.builder,
        state.simplifier);
  }
  // The relation's node reads its tables ungrouped. When the plan that won
  // reads them one bucket-group at a time, that is a different read, so the
  // relation is rebuilt over different scans. A leaf without a connector
  // partitioning asks for the node as it is.
  const Partitioning& partitioning = leaf->outputPartitioning();
  if (partitioning.partitionType == nullptr ||
      partitioning == node->physicalProperties().globalPartition) {
    return node;
  }
  NodeCP grouped = GroupedRead::rewrite(node, state.numWorkers, state.builder);
  VELOX_CHECK(
      grouped->physicalProperties().globalPartition == partitioning,
      "A grouped read must have the partitioning the join plan chose");
  return grouped;
}

// Emits a relation and the defined columns over it that a consumer above reads.
NodeCP emitLeaf(const LeafOp* leaf, EmitState& state) {
  NodeCP node = leafNode(leaf, state);
  return projectDefined(
      node,
      definedColumnReads(
          leaf->cover(),
          /*collapsed=*/{},
          PlanObjectSet::fromObjects(node->outputColumns()),
          state),
      state.graph.coverOutputColumns(leaf->cover()),
      state);
}

// Builds a new `Unnest` IR node over the plan `unnest` expands.
// `unnestExpressions`, `unnestColumns`, and `ordinalityColumn` come from the
// original Unnest IR node stored on the Unnest relation.
NodeCP buildUnnest(const UnnestOp* unnest, NodeCP input, EmitState& state) {
  const auto& edge = state.graph.edges()[unnest->edgeIndex];
  const int8_t unnestRelId = edge.rightEndpoints().min();
  const auto* origUnnest =
      state.graph.relation(unnestRelId).node()->as<Unnest>();

  const DefinedColumnReads reads = definedColumnReads(
      unnest->cover(),
      collapsedColumns(state.graph.coverColumnReps(unnest->input->cover())),
      PlanObjectSet::fromObjects(input->outputColumns()),
      state);
  ExprVector unnestExpressions =
      rewrite(origUnnest->unnestExpressions(), reads.belowProject, state);

  // Inner edges that crossed alongside the Unnest constrain what it produced,
  // so they filter its output: both sides of each equality are columns of this
  // node. Conjuncts from the filter pool that this cover makes ready are
  // applied here too — after the expansion, since one may read an unnested
  // column. The Filter sits above the Project that computes defined columns.
  ExprVector predicates = rewrite(
      takeReadyConjuncts(state.graph, unnest->cover(), state.fired),
      reads.aboveProject,
      state);
  appendAll(
      predicates,
      filterEdgeEqualities(unnest->filterEdges, reads.aboveProject, state));

  // The expansion replicates the columns a consumer above the cover demands,
  // plus those the predicates above read: the Filter sits on this node's
  // output, so its inputs have to survive the expansion even when nothing
  // above wants them.
  PlanObjectSet needed = state.graph.coverOutputColumns(unnest->cover());
  needed.unionColumns(predicates);
  PlanObjectSet replicated{needed};
  replicated.unionSet(reads.readColumns);
  ColumnVector replicatedColumns;
  appendNarrowed(
      replicatedColumns,
      input,
      replicated,
      state.graph.coverColumns(unnest->cover()));

  ColumnVector outputColumns{replicatedColumns};
  for (const auto& perExpr : origUnnest->unnestColumns()) {
    for (const auto* column : perExpr) {
      outputColumns.push_back(column);
    }
  }
  if (origUnnest->ordinalityColumn() != nullptr) {
    outputColumns.push_back(origUnnest->ordinalityColumn());
  }
  if (origUnnest->isOuter()) {
    outputColumns.push_back(origUnnest->markerColumn());
  }

  NodeCP node = PhysicalJoin::makeUnnest(
      {input,
       std::move(unnestExpressions),
       std::move(replicatedColumns),
       origUnnest->unnestColumns(),
       origUnnest->ordinalityColumn(),
       origUnnest->markerColumn(),
       std::move(outputColumns)},
      state.builder,
      state.simplifier);

  node = projectDefined(node, reads, needed, state);
  if (!predicates.empty()) {
    node = state.builder.make<Filter>({node, std::move(predicates)});
  }
  return node;
}

// Narrows `outputColumns` for semi/anti joins to columns from the semi'd side,
// plus the mark for the project forms. Keys off the orientation-resolved
// `joinType`, so a left-form and its build-side-flipped right form (operands
// swapped) yield identical output columns. Returns std::nullopt for
// inner/outer (caller's columns are correct).
std::optional<ColumnVector> narrowSemiAntiOutput(
    velox::core::JoinType joinType,
    const ColumnVector& outputColumns,
    NodeCP leftNode,
    NodeCP rightNode,
    ColumnCP markColumn) {
  using velox::core::JoinType;
  switch (joinType) {
    // A counting semi join is its own mirror, so the semi'd side is the probe
    // in either orientation.
    case JoinType::kLeftSemiFilter:
    case JoinType::kAnti:
    case JoinType::kCountingLeftSemiFilter:
      return leftNode->outputsAmong(outputColumns);
    case JoinType::kRightSemiFilter:
      return rightNode->outputsAmong(outputColumns);
    case JoinType::kLeftSemiProject: {
      ColumnVector columns = leftNode->outputsAmong(outputColumns);
      if (markColumn != nullptr) {
        columns.push_back(markColumn);
      }
      return columns;
    }
    case JoinType::kRightSemiProject: {
      ColumnVector columns = rightNode->outputsAmong(outputColumns);
      if (markColumn != nullptr) {
        columns.push_back(markColumn);
      }
      return columns;
    }
    default:
      return std::nullopt;
  }
}

// Returns the expression of the defined column that is `column`, or that
// `column` represents under the join, read through `throughKeys`. `throughKeys`
// maps each build-side key column to the probe-side key it equals on every
// emitted row, and `overInputs` reads an expression over the join's inputs.
// Returns nullptr when no such expression reads only `emitted`.
ExprCP definedThroughKeys(
    ColumnCP column,
    const ExprFactory::ExprSubstitution& throughKeys,
    const ExprFactory::ExprSubstitution& overInputs,
    const folly::F14FastMap<ColumnCP, ColumnCP>& representatives,
    const PlanObjectSet& emitted,
    EmitState& state) {
  for (const auto& defined : state.graph.definedColumns()) {
    const auto it = representatives.find(defined.column);
    if (defined.column != column &&
        (it == representatives.end() || it->second != column)) {
      continue;
    }
    ExprCP expr = state.exprs.replace(
        state.exprs.replace(defined.expr, overInputs), throughKeys);
    if (emitted.containsColumns(expr)) {
      return expr;
    }
  }
  return nullptr;
}

// Produces the demanded columns above a node that emitted the other member of
// an equated pair, binding each absent column to the equal one that is
// present, or a defined column to its expression over what is present. The
// keys are oriented: `leftKeys` is the emitted (probe) side. `overInputs` reads
// an expression over the join's inputs, and `representatives` are the join
// cover's column representatives.
NodeCP projectDemanded(
    NodeCP node,
    const ColumnVector& demanded,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    const ExprFactory::ExprSubstitution& overInputs,
    const folly::F14FastMap<ColumnCP, ColumnCP>& representatives,
    EmitState& state) {
  if (node->outputColumns() == demanded) {
    return node;
  }
  VELOX_CHECK_EQ(leftKeys.size(), rightKeys.size());
  const auto emitted = PlanObjectSet::fromObjects(node->outputColumns());
  ExprFactory::ExprSubstitution throughKeys;
  for (size_t i = 0; i < rightKeys.size(); ++i) {
    if (rightKeys[i]->isColumn()) {
      throughKeys.emplace(rightKeys[i], leftKeys[i]);
    }
  }

  ExprVector exprs;
  exprs.reserve(demanded.size());
  for (ColumnCP column : demanded) {
    if (emitted.contains(column)) {
      exprs.push_back(column);
      continue;
    }
    if (const auto it = throughKeys.find(column); it != throughKeys.end()) {
      VELOX_CHECK(
          emitted.containsColumns(it->second),
          "Key equated with a demanded column must read only columns the join "
          "emits: {}",
          column->toString());
      exprs.push_back(it->second);
      continue;
    }
    ExprCP replacement = definedThroughKeys(
        column, throughKeys, overInputs, representatives, emitted, state);
    VELOX_CHECK_NOT_NULL(
        replacement,
        "Demanded column is absent from the join output and is neither equated "
        "to an emitted column nor computable from one: {}",
        column->toString());
    exprs.push_back(replacement);
  }
  return state.builder.make<Project>(
      {node, std::move(exprs), ColumnVector{demanded}});
}

NodeCP buildJoin(
    const JoinOp* join,
    NodeCP left,
    NodeCP right,
    ColumnVector outputColumns,
    const PlanObjectSet& inputColumns,
    const DefinedColumnReads& reads,
    const ColumnVector& sources,
    EmitState& state) {
  const auto& edge = state.graph.edges()[join->edgeIndex];
  const bool isInner = edge.joinType() == velox::core::JoinType::kInner;

  // True when the cover may have collapsed a demanded column onto the build
  // side, leaving the probe-only output short of it.
  const bool mayNeedProject =
      join->joinType == velox::core::JoinType::kCountingLeftSemiFilter;
  ColumnVector demanded;
  if (mayNeedProject) {
    demanded = outputColumns;
  }

  // A semi-project join outputs its mark last.
  const auto insertBeforeMark = [&](ColumnCP column) {
    outputColumns.insert(
        std::ranges::find(outputColumns, edge.markColumn()), column);
  };

  // The join outputs what the defined columns computed above it read.
  PlanObjectSet needed = PlanObjectSet::fromObjects(outputColumns);
  reads.readColumns.forEach<Column>([&](ColumnCP column) {
    if (!needed.contains(column)) {
      insertBeforeMark(column);
    }
  });
  if (auto narrowed = narrowSemiAntiOutput(
          join->joinType, outputColumns, left, right, edge.markColumn())) {
    outputColumns = std::move(*narrowed);
  }

  // If DPhyp chose the swapped orientation, the left eligibility side covers
  // join->right; swap keys.
  ExprVector leftKeys{edge.leftKeys()};
  ExprVector rightKeys{edge.rightKeys()};
  if (edge.leftEligibility().isSubset(join->right->cover())) {
    std::swap(leftKeys, rightKeys);
  }

  // Additional inner edges this join applies (a cyclic join graph can have
  // several edges crossing one partition), each orientation-corrected
  // independently. `keyEdges` are guaranteed to split across the two
  // children, so they conjoin into the join keys. Filter edges are kept
  // separately.
  VELOX_DCHECK(isInner || join->keyEdges.empty());
  for (size_t keyEdgeIndex : join->keyEdges) {
    const auto& keyEdge = state.graph.edges()[keyEdgeIndex];
    const bool forward =
        keyEdge.leftEligibility().isSubset(join->left->cover()) &&
        keyEdge.rightEligibility().isSubset(join->right->cover());
    ExprVector keyEdgeLeftKeys{keyEdge.leftKeys()};
    ExprVector keyEdgeRightKeys{keyEdge.rightKeys()};
    if (!forward) {
      std::swap(keyEdgeLeftKeys, keyEdgeRightKeys);
    }
    appendAll(leftKeys, keyEdgeLeftKeys);
    appendAll(rightKeys, keyEdgeRightKeys);
  }

  // A non-inner join applies its edge filter as the join condition. Conjuncts
  // newly eligible at this cover and filter-edge equalities run above the
  // join; putting them in a non-inner condition would null-pad rejected rows
  // instead of dropping them. An inner join's conjunct also runs above when it
  // reads a defined column computed there.
  ExprVector filter;
  ExprVector readyAbove;
  if (isInner) {
    const auto computed = PlanObjectSet::fromObjects(reads.columns);
    for (ExprCP conjunct :
         takeReadyConjuncts(state.graph, join->cover(), state.fired)) {
      (conjunct->columns().hasIntersection(computed) ? readyAbove : filter)
          .push_back(conjunct);
    }
  } else {
    filter = ExprVector{edge.filter()};
    readyAbove = takeReadyConjuncts(state.graph, join->cover(), state.fired);
  }

  leftKeys = rewrite(leftKeys, reads.belowProject, state);
  rightKeys = rewrite(rightKeys, reads.belowProject, state);
  filter = rewrite(filter, reads.belowProject, state);

  // A counting semi join keeps the probe keys, from which `projectDemanded`
  // restores a demanded column the cover collapsed onto the build key.
  if (mayNeedProject) {
    const PlanObjectSet present = PlanObjectSet::fromObjects(outputColumns);
    const PlanObjectSet keyColumns = PlanObjectSet::columnsOf(leftKeys);
    for (ColumnCP column : left->outputColumns()) {
      if (!present.contains(column) && keyColumns.contains(column)) {
        outputColumns.push_back(column);
      }
    }
  }

  ExprVector aboveJoin =
      filterEdgeEqualities(join->filterEdges, reads.aboveProject, state);
  appendAll(aboveJoin, rewrite(readyAbove, reads.aboveProject, state));

  // The cover collapses the equated columns of a filter edge to one
  // representative, so the narrowed output carries only that one. The filter
  // reads both, and both are emitted by the children — the collapse spans the
  // two child covers, so neither child applied it — so keep them here.
  if (!aboveJoin.empty()) {
    const auto extraColumns = PlanObjectSet::columnsOf(aboveJoin);
    PlanObjectSet present;
    for (ColumnCP column : outputColumns) {
      present.add(column);
    }
    const auto addFilterColumn = [&](ColumnCP column) {
      if (extraColumns.contains(column) && !present.contains(column)) {
        insertBeforeMark(column);
        present.add(column);
      }
    };
    for (size_t i = 0; i < edge.outputColumns().size(); ++i) {
      addFilterColumn(edge.outputColumns()[i]);
    }
    for (NodeCP side : {left, right}) {
      for (ColumnCP column : side->outputColumns()) {
        addFilterColumn(column);
      }
    }
  }

  ColumnVector sourceColumns;
  sourceColumns.reserve(outputColumns.size());
  for (ColumnCP output : outputColumns) {
    const auto it = std::ranges::find(edge.outputColumns(), output);
    ColumnCP source =
        inputColumns.contains(output) || it == edge.outputColumns().end()
        ? output
        : sources[it - edge.outputColumns().begin()];
    VELOX_CHECK(
        inputColumns.contains(source) ||
            (it != edge.outputColumns().end() && source == output),
        "Join output source is not emitted by either input: {}",
        source->toString());
    sourceColumns.push_back(source);
  }

  NodeCP node = state.joinFactory(
      {left,
       right,
       join->joinType,
       // The projection below reads these, so they outlive the Join.
       leftKeys,
       rightKeys,
       std::move(filter),
       edge.nullAware(),
       edge.nullAsValue(),
       std::move(outputColumns),
       std::move(sourceColumns)});
  needed.unionColumns(aboveJoin);
  // `projectDemanded` binds a demanded column through the probe-side keys.
  if (mayNeedProject) {
    needed.unionColumns(leftKeys);
  }
  node = projectDefined(node, reads, needed, state);
  if (!aboveJoin.empty()) {
    node = state.builder.make<Filter>({node, std::move(aboveJoin)});
  }
  // A probe-only join emits its probe side, so a demanded column that the
  // equated class placed on the other side is absent. Both hold the same value
  // on every emitted row, so bind it to its partner through the keys.
  if (mayNeedProject) {
    node = projectDemanded(
        node,
        demanded,
        leftKeys,
        rightKeys,
        reads.belowProject,
        state.graph.coverColumnReps(join->cover()),
        state);
  }
  return node;
}

// Lowers an antijoin played in its reversed (build-on-the-preserved-side)
// orientation. There is no `kAnti` build-side flip in Velox, so synthesize
// it: a kRightSemiProject (probe = `probe`, the edge's right side; build =
// `build`, the preserved left side) emits each build row plus a mark for a
// probe match; `Filter(not mark)` keeps the unmatched rows (the antijoin
// result); a Project drops the mark, restoring the antijoin schema. The mark is
// fresh and never escapes this subtree. The conjuncts ready at this cover read
// only the preserved side, so they filter the build input.
//
// TODO: Replace this synthesis (and the reversedAnti orientation marker)
// with a plain kRightAnti relabel once Velox adds that join type:
// https://github.com/facebookincubator/velox/issues/17815.
NodeCP buildReversedAnti(
    const JoinOp* join,
    NodeCP probe,
    NodeCP build,
    const ColumnVector& outputColumns,
    const ExprFactory::ExprSubstitution& substitution,
    EmitState& state) {
  const auto& edge = state.graph.edges()[join->edgeIndex];

  NodeCP buildNode = build;
  ExprVector ready = rewrite(
      takeReadyConjuncts(state.graph, join->cover(), state.fired),
      substitution,
      state);
  if (!ready.empty()) {
    buildNode = state.builder.make<Filter>({buildNode, std::move(ready)});
  }

  const ColumnVector antiOutput = build->outputsAmong(outputColumns);
  ColumnCP mark = Column::createBoolean("mark");
  ColumnVector joinOutput{antiOutput};
  joinOutput.push_back(mark);

  // edge.leftKeys reference the preserved (build) side, rightKeys the probe
  // side. The IR Join's leftKeys must reference its left (probe) input.
  NodeCP marked = state.joinFactory(
      {probe,
       buildNode,
       JoinOp::emittedJoinType(join->joinType, join->reversedAnti),
       rewrite(ExprVector{edge.rightKeys()}, substitution, state),
       rewrite(ExprVector{edge.leftKeys()}, substitution, state),
       rewrite(ExprVector{edge.filter()}, substitution, state),
       edge.nullAware(),
       edge.nullAsValue(),
       std::move(joinOutput)});

  NodeCP filtered = state.builder.make<Filter>(
      {marked, ExprVector{state.exprs.makeNot(mark)}});

  // Project away the mark, restoring the antijoin's output schema. Every
  // entry is a pass-through of the preserved-side column.
  ExprVector projectExprs;
  projectExprs.reserve(antiOutput.size());
  for (ColumnCP column : antiOutput) {
    projectExprs.push_back(column);
  }
  return state.builder.make<Project>(
      {filtered, std::move(projectExprs), antiOutput});
}

// Restores the cluster root's exact output schema. An equivalence collapse may
// require binding a target name to its representative; a filter above a join
// may only require dropping its temporary input columns.
NodeCP restoreRootOutput(
    NodeCP result,
    const folly::F14FastMap<ColumnCP, ColumnCP>& rootReps,
    const ColumnVector& rootOutputColumns,
    EmitState& state) {
  if (result->outputColumns() == rootOutputColumns) {
    return result;
  }
  return restoreTargets(result, rootReps, rootOutputColumns, state);
}

// An exchange of 'input' to 'partitioning', whose keys are columns of 'input'.
NodeCP makeExchange(NodeCP input, Partitioning partitioning, EmitState& state) {
  const Placement placement =
      Exchange::placementAfter(input, partitioning, state.oneDriverPerTask);
  return state.builder.make<Exchange>(
      {input, std::move(partitioning), placement});
}

// The requests of a key-shipping join: a second read of the probe's state,
// grouped on its join keys within each task, each group with the return key of
// one of its rows. Each task sends each key once. Returns the requests and
// their columns: the keys, then the return key.
std::pair<NodeCP, ColumnVector> emitRequests(
    const KeyShippingJoinOp* join,
    EmitState& state) {
  const auto* read = state.graph.relation(join->left->as<LeafOp>()->relationId)
                         .node()
                         ->as<WorkingTable>();
  auto readKey = read->key();
  readKey.outputColumns.clear();
  for (ColumnCP column : read->outputColumns()) {
    readKey.outputColumns.push_back(Column::createWithUnknownValue(column));
  }
  const ColumnVector& readColumns = readKey.outputColumns;

  ExprVector groupingKeys;
  ColumnVector requestColumns;
  for (uint32_t position : join->keyPositions) {
    groupingKeys.push_back(readColumns[position]);
    requestColumns.push_back(
        Column::createWithUnknownValue(readColumns[position]));
  }
  ColumnCP returnKey = readColumns[join->returnPosition];
  requestColumns.push_back(Column::createWithUnknownValue(returnKey));
  const auto* returnAddress = state.builder.makeAggregate(
      state.builder.functionNames().arbitrary,
      returnKey->value(),
      ExprVector{returnKey},
      FunctionSet{},
      /*isDistinct=*/false,
      /*condition=*/nullptr,
      /*intermediateType=*/returnKey->value().type,
      /*orderKeys=*/{},
      /*orderTypes=*/{});

  NodeCP secondRead = state.builder.make<WorkingTable>(std::move(readKey));
  if (!state.oneDriverPerTask) {
    secondRead = makeExchange(
        secondRead,
        Partitioning::hash(PropertyScope::kDriver, groupingKeys),
        state);
  }
  NodeCP requests = state.builder.make<Aggregation>(
      {.input = secondRead,
       .groupingKeys = std::move(groupingKeys),
       .aggregates = {returnAddress},
       .outputColumns = requestColumns});
  return {requests, std::move(requestColumns)};
}

// The replies a key-shipping join joins its probe with, over 'build', the
// emitted build side: the build rows that match a request, on the task that
// asked. Each task asks for each key once, so each matching row arrives once.
// They carry the build side's columns, so the join with the probe resolves as
// an ordinary join's does.
NodeCP
emitReplies(const KeyShippingJoinOp* join, NodeCP build, EmitState& state) {
  auto [requests, requestColumns] = emitRequests(join, state);
  ColumnCP returnColumn = requestColumns.back();
  requestColumns.pop_back();

  Partitioning requestPartitioning = join->right->outputPartitioning();
  requestPartitioning.keys =
      ExprVector(requestColumns.begin(), requestColumns.end());
  requests = makeExchange(requests, std::move(requestPartitioning), state);

  const ExprVector buildKeys = rewrite(
      join->buildKeys,
      collapsedColumns(state.graph.coverColumnReps(join->right->cover())),
      state);
  ColumnVector matchedColumns{returnColumn};
  appendAll(matchedColumns, build->outputColumns());
  NodeCP matched = state.joinFactory(
      {requests,
       build,
       velox::core::JoinType::kInner,
       ExprVector(requestColumns.begin(), requestColumns.end()),
       buildKeys,
       /*filter=*/{},
       /*nullAware=*/false,
       /*nullAsValue=*/false,
       std::move(matchedColumns)});

  Partitioning replyPartitioning = join->left->outputPartitioning();
  replyPartitioning.keys = {returnColumn};
  NodeCP replies = makeExchange(matched, std::move(replyPartitioning), state);
  return state.builder.make<Project>(
      {replies, toExprs(build->outputColumns()), build->outputColumns()});
}

// Emits a join op and everything below it. `rootOutputColumns` is non-null only
// for the cluster root, whose exact output is restored by a Project when
// necessary.
NodeCP emitJoin(
    const JoinOp* join,
    EmitState& state,
    const ColumnVector* rootOutputColumns) {
  NodeCP left = emitOp(join->left, state);
  NodeCP right = emitOp(join->right, state);
  if (join->is(MemoOpKind::kKeyShippingJoin)) {
    right = emitReplies(join->as<KeyShippingJoinOp>(), right, state);
  }

  PlanObjectSet inputColumns =
      PlanObjectSet::fromObjects(left->outputColumns());
  inputColumns.unionObjects(right->outputColumns());
  const DefinedColumnReads reads = definedColumnReads(
      join->cover(),
      collapsedColumns(mergedChildReps(join, state)),
      inputColumns,
      state);

  // The join edge records each output's source as the column it was before
  // the children collapsed it.
  const auto& edge = state.graph.edges()[join->edgeIndex];
  ColumnVector sources;
  sources.reserve(edge.sourceColumns().size());
  for (ColumnCP source : edge.sourceColumns()) {
    const auto it = reads.belowProject.find(source);
    sources.push_back(
        it == reads.belowProject.end() ? source : it->second->as<Column>());
  }

  // A reversed anti join outputs its preserved side, whose own subtree computes
  // the defined columns it outputs.
  VELOX_CHECK(
      !join->reversedAnti || reads.columns.empty(),
      "Reversed anti join must not compute a defined column: {}",
      reads.columns.front()->toString());
  const auto buildWithOutput = [&](ColumnVector outputColumns) {
    return join->reversedAnti
        ? buildReversedAnti(
              join, left, right, outputColumns, reads.belowProject, state)
        : buildJoin(
              join,
              left,
              right,
              std::move(outputColumns),
              inputColumns,
              reads,
              sources,
              state);
  };

  if (rootOutputColumns == nullptr) {
    return buildWithOutput(
        joinOutputColumns(join, state.graph, left, right, sources));
  }

  const auto rootReps = state.graph.coverColumnReps(join->cover());
  ColumnVector outputColumns = hasCollapsedTarget(rootReps, *rootOutputColumns)
      ? joinOutputColumns(join, state.graph, left, right, sources)
      : ColumnVector{*rootOutputColumns};
  return restoreRootOutput(
      buildWithOutput(std::move(outputColumns)),
      rootReps,
      *rootOutputColumns,
      state);
}

// Emits an Unnest op and everything below it. `rootOutputColumns` as in
// `emitJoin`.
NodeCP emitUnnest(
    const UnnestOp* unnest,
    EmitState& state,
    const ColumnVector* rootOutputColumns) {
  NodeCP result = buildUnnest(unnest, emitOp(unnest->input, state), state);
  if (rootOutputColumns == nullptr) {
    return result;
  }
  const auto rootReps = state.graph.coverColumnReps(unnest->cover());
  return restoreRootOutput(result, rootReps, *rootOutputColumns, state);
}

// A shuffle partitions on columns of the row it shuffles. A key that reads
// columns is a column of the graph, so only a constant key is computed here.
NodeCP emitExchange(const ExchangeOp* exchange, EmitState& state) {
  Partitioning partitioning = exchange->outputPartitioning();
  for (ExprCP key : partitioning.keys) {
    VELOX_CHECK(
        key->isColumn() || key->columns().empty(),
        "Shuffle key must be a column or a constant: {}",
        key->toString());
  }
  auto [keyed, columnKeys] = PrecomputeProjections::materializeKeys(
      emitOp(exchange->input, state),
      partitioning.keys,
      state.builder,
      state.simplifier);
  partitioning.keys = std::move(columnKeys);
  return makeExchange(keyed, std::move(partitioning), state);
}

NodeCP emitOp(MemoOpCP op, EmitState& state) {
  switch (op->kind()) {
    case MemoOpKind::kLeaf:
      return emitLeaf(op->as<LeafOp>(), state);
    case MemoOpKind::kJoin:
    case MemoOpKind::kKeyShippingJoin:
      return emitJoin(op->as<JoinOp>(), state, /*rootOutputColumns=*/nullptr);
    case MemoOpKind::kUnnest:
      return emitUnnest(
          op->as<UnnestOp>(), state, /*rootOutputColumns=*/nullptr);
    case MemoOpKind::kExchange:
      return emitExchange(op->as<ExchangeOp>(), state);
  }
  VELOX_UNREACHABLE();
}

} // namespace

NodeCP JoinTreeEmitter::emit(
    MemoOpCP root,
    const JoinHypergraph& graph,
    const ColumnVector& rootOutputColumns,
    Builder& builder,
    ExprSimplifier& simplifier,
    int32_t numWorkers,
    bool oneDriverPerTask,
    JoinFactory joinFactory) {
  VELOX_CHECK_NOT_NULL(root);
  EmitState state{
      graph, builder, simplifier, numWorkers, oneDriverPerTask, joinFactory};
  NodeCP result{nullptr};
  switch (root->kind()) {
    case MemoOpKind::kLeaf:
      result = emitLeaf(root->as<LeafOp>(), state);
      break;
    case MemoOpKind::kJoin:
    case MemoOpKind::kKeyShippingJoin:
      result = emitJoin(root->as<JoinOp>(), state, &rootOutputColumns);
      break;
    case MemoOpKind::kUnnest:
      result = emitUnnest(root->as<UnnestOp>(), state, &rootOutputColumns);
      break;
    case MemoOpKind::kExchange:
      // The chosen join-tree root is never an exchange: a final gather is added
      // by the fragment splitter, not enumerated into the memo.
      VELOX_UNREACHABLE("Join-tree root cannot be an exchange");
  }
  VELOX_CHECK_NOT_NULL(result);
  checkRootOutput(result, rootOutputColumns);
  checkAllConjunctsPlaced(state);
  return result;
}

NodeCP JoinTreeEmitter::emitComponents(
    const std::vector<MemoOpCP>& componentRoots,
    const JoinHypergraph& graph,
    const ColumnVector& rootOutputColumns,
    Builder& builder,
    ExprSimplifier& simplifier,
    int32_t numWorkers,
    bool oneDriverPerTask,
    JoinFactory joinFactory,
    JoinFactory crossJoinFactory) {
  VELOX_CHECK_GE(
      componentRoots.size(),
      2,
      "emitComponents requires at least two components");
  EmitState state{
      graph, builder, simplifier, numWorkers, oneDriverPerTask, joinFactory};

  // Emit each component subtree first, sharing one `fired` vector so a
  // cross-component conjunct is placed once, at a fold below.
  std::vector<NodeCP> emitted;
  emitted.reserve(componentRoots.size());
  for (MemoOpCP root : componentRoots) {
    emitted.push_back(emitOp(root, state));
  }

  // A target collapsed to a representative within a component must be
  // re-materialized by name; the final fold then emits representatives and a
  // Project restores the target names. With no such collapse the final fold
  // emits `rootOutputColumns` directly and no Project is needed.
  RelationSet fullCover;
  for (MemoOpCP root : componentRoots) {
    fullCover.unionSet(root->cover());
  }
  const auto rootReps = graph.coverColumnReps(fullCover);
  const bool collapsed = hasCollapsedTarget(rootReps, rootOutputColumns);

  // A subtree of the fold and the relations it covers.
  struct Subtree {
    NodeCP node;
    RelationSet cover;
  };

  // Joins `build` to `probe` as a cross product. Its condition is the conjuncts
  // the joined cover makes ready.
  const auto crossJoin = [&](const Subtree& probe, Subtree build) {
    // A cross product is keyless: replicate the build so the probe keeps its
    // partitioning and a single-task (Values / global-aggregate) or scan build
    // is isolated in its own fragment instead of co-locating with a parallel
    // probe.
    if (numWorkers > 1) {
      const Partitioning replicated = Partitioning::globalReplicatedTo(
          probe.node->physicalProperties().globalPartition);
      if (!build.node->physicalProperties().globalPartition.sameClassAs(
              replicated)) {
        build.node = builder.make<Exchange>(
            {build.node,
             replicated,
             Exchange::placementAfter(
                 build.node, replicated, oneDriverPerTask)});
      }
    }
    RelationSet cover = probe.cover;
    cover.unionSet(build.cover);
    ColumnVector columns = (cover == fullCover && !collapsed)
        ? ColumnVector{rootOutputColumns}
        : coverNarrowedColumns(state.graph, cover, probe.node, build.node);
    PlanObjectSet inputColumns =
        PlanObjectSet::fromObjects(probe.node->outputColumns());
    inputColumns.unionObjects(build.node->outputColumns());
    ColumnVector sourceColumns;
    sourceColumns.reserve(columns.size());
    for (ColumnCP output : columns) {
      VELOX_CHECK(
          inputColumns.contains(output),
          "Cross join output is not emitted by either input: {}",
          output->toString());
      sourceColumns.push_back(output);
    }
    const auto substitution = collapsedColumns(graph.coverColumnReps(cover));
    NodeCP node = crossJoinFactory(
        {probe.node,
         build.node,
         velox::core::JoinType::kInner,
         /*leftKeys=*/ExprVector{},
         /*rightKeys=*/ExprVector{},
         rewrite(
             takeReadyConjuncts(state.graph, cover, state.fired),
             substitution,
             state),
         /*nullAware=*/false,
         /*nullAsValue=*/false,
         std::move(columns),
         std::move(sourceColumns)});
    return Subtree{node, cover};
  };

  // Joins `part` to `folded` as its build, or starts `folded` with it.
  const auto fold = [&](std::optional<Subtree>& folded, const Subtree& part) {
    folded = folded.has_value() ? crossJoin(*folded, part) : part;
  };
  const auto component = [&](size_t i) {
    return Subtree{emitted[i], componentRoots[i]->cover()};
  };
  // Descending by cardinality. A known cardinality sorts before an unknown one
  // (an unknown is never the larger); ties — including two unknowns — break
  // deterministically on the component index.
  const auto bySize = [&](size_t lhs, size_t rhs) {
    const std::optional<float> lhsCard = componentRoots[lhs]->cost.cardinality;
    const std::optional<float> rhsCard = componentRoots[rhs]->cost.cardinality;
    if (lessThan(rhsCard, lhsCard)) {
      return true;
    }
    if (lessThan(lhsCard, rhsCard)) {
      return false;
    }
    if (lhsCard.has_value() != rhsCard.has_value()) {
      return lhsCard.has_value();
    }
    return lhs < rhs;
  };

  std::vector<size_t> order;
  std::vector<size_t> singleRows;
  for (size_t i = 0; i < componentRoots.size(); ++i) {
    (emitted[i]->atMostOneRow() ? singleRows : order).push_back(i);
  }
  std::ranges::sort(order, bySize);

  // Folding the single-row components first, or joining their row early, can
  // place a conjunct at a fold with fewer rows. A non-deterministic conjunct
  // would then run fewer times. So while one is pending, the single-row
  // components fold last, one at a time, in size order.
  const bool nonDeterministic = std::ranges::any_of(
      readyConjuncts(graph, fullCover, state.fired), [&](size_t i) {
        return graph.filterConjuncts()[i].expr->containsNonDeterministic();
      });
  std::optional<Subtree> singleRow;
  if (nonDeterministic) {
    std::ranges::sort(singleRows, bySize);
    appendAll(order, singleRows);
  } else {
    for (size_t i : singleRows) {
      fold(singleRow, component(i));
    }
  }

  // The one row joins as soon as a conjunct connects it to the rows so far. A
  // conjunct applied earlier shrinks the input of every later cross product.
  std::optional<Subtree> result;
  for (size_t i : order) {
    fold(result, component(i));
    if (singleRow.has_value() &&
        connects(graph, result->cover, singleRow->cover, state.fired)) {
      fold(result, *singleRow);
      singleRow.reset();
    }
  }
  if (singleRow.has_value()) {
    fold(result, *singleRow);
  }

  NodeCP node = result->node;
  if (collapsed) {
    node = restoreTargets(node, rootReps, rootOutputColumns, state);
  }

  checkRootOutput(node, rootOutputColumns);
  checkAllConjunctsPlaced(state);
  return node;
}

} // namespace facebook::axiom::optimizer

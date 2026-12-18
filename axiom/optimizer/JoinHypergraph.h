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
#include <optional>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/small_vector.h>

#include "axiom/optimizer/JoinEdge.h"
#include "axiom/optimizer/Node.h"
#include "axiom/optimizer/PlanObject.h"
#include "axiom/optimizer/QueryGraphContext.h"
#include "axiom/optimizer/Relation.h"
#include "axiom/optimizer/RelationSet.h"

namespace facebook::axiom::optimizer {

/// A single boolean predicate that must be evaluated somewhere in
/// the chosen join tree. `relations` is the set of cluster leaves
/// whose columns the predicate references; the emitter places the
/// conjunct at the lowest join whose cover ⊇ `relations`. `expr` is
/// required at construction; default-null is only the
/// aggregate-init placeholder. Only free (inner-join / WHERE) conjuncts
/// live here; outer-join ON-clause conjuncts are edge-pinned via
/// `JoinEdge::filter` instead.
struct FilterConjunct {
  ExprCP expr{nullptr};
  RelationSet relations;
  /// True for a predicate of the Filter above the cluster's root. The emitter
  /// places it like any conjunct, and the cost model leaves it out of every
  /// estimate, so taking the Filter in changes no estimate join enumeration
  /// uses.
  ///
  /// TODO: Remove `absorbed` once the cost model estimates a column padded by
  /// an outer join as possibly NULL.
  bool absorbed{false};
};

/// A column the graph defines for a computed join key: a key that is not a
/// column and reads at least one. Edges, edge filters and filter conjuncts read
/// the column in place of the key, so a key shared by several joins is computed
/// once and read as a column above.
struct DefinedColumn {
  /// The column edges, edge filters and conjuncts read in place of `expr`.
  ColumnCP column{nullptr};
  /// The key. Reads columns of relations and fresh outputs of joins, never
  /// another defined column.
  ExprCP expr{nullptr};
  /// The relations whose columns `expr` reads, including the eligibility of
  /// each outer join that makes a column it reads. A subplan whose cover
  /// contains them can compute `column`.
  RelationSet relations;
};

/// Two expressions equal on every row of a subplan whose cover contains
/// `relations`: an equality a relation's Filter applies, or an equality
/// conjunct over two or more relations. Each side reads a column, and reads a
/// computed key as its defined column.
struct Equality {
  ExprCP left{nullptr};
  ExprCP right{nullptr};
  RelationSet relations;
};

/// The hypergraph DPhyp enumerates over: a set of relations
/// (atomic join inputs) connected by hyperedges (predicates).
///
/// Each edge's eligibility sides form its Total Eligibility Set (TES) — the
/// relations that must already be in the joined set before the edge can fire.
///
/// Typical use: call `addRelation` once for each base input, then
/// `addEdge` once for each predicate, then pass the result to DPhyp for plan
/// enumeration.
///
/// Invariants (maintained across construction):
///   - `relations()[i].id() == i`.
///   - Every relation id referenced by an edge is in
///     `[0, relations().size())`.
class JoinHypergraph {
 public:
  struct CrossingEdge {
    /// Index into `edges()`.
    size_t index;
    /// True when the edge's left eligibility side is in the left input.
    bool leftToRight;
  };

  struct CrossingEdges {
    /// Edges whose eligibility sides split cleanly across the two inputs.
    folly::small_vector<CrossingEdge, 4> joinEdges;
    /// Inner edges covered by both inputs that must be applied as filters.
    std::vector<size_t> filterEdges;
  };

  /// Constructs a Relation with the next assigned id and adds it
  /// to the hypergraph. Returns the assigned id.
  int8_t addRelation(
      NodeCP node,
      std::optional<float> cardinality,
      PlanObjectSet columns);

  /// Registers an Unnest IR node as its own relation and tracks its id
  /// for connectivity checks. `node` must be an Unnest. Returns the
  /// assigned id.
  int8_t addUnnestRelation(
      NodeCP node,
      std::optional<float> cardinality,
      PlanObjectSet columns);

  /// Relations an unnest edge expands. These produce rows only for the
  /// relations they expand, so they have no plan of their own and enumeration
  /// reaches them only by applying the edge. An Unnest of a constant expands
  /// nothing, carries no edge, and is an ordinary source rather than one of
  /// these.
  const RelationSet& expandedRelationIds() const {
    return expandedRelationIds_;
  }

  /// Appends an edge whose endpoints and eligibility sides must reference only
  /// relations already in `relations()`. Throws if this invariant is violated.
  void addEdge(JoinEdge edge);

  /// A join as the query writes it: the relations of its left and right
  /// operands.
  struct WrittenJoin {
    RelationSet left;
    RelationSet right;
  };

  /// Appends a written join. Joins are added children before parents.
  void addWrittenJoin(WrittenJoin join) {
    writtenJoins_.push_back(join);
  }

  /// The joins as the query writes them, children before parents.
  const std::vector<WrittenJoin>& writtenJoins() const {
    return writtenJoins_;
  }

  /// Throws unless `appliedEdges` — the edges a finished plan applies, indexed
  /// into `edges()` — enforce every edge's equalities. A plan that drops one
  /// returns rows the query excludes.
  ///
  /// An edge need not appear in `appliedEdges` itself: equality is transitive,
  /// so applying `a = b` and `b = c` enforces `a = c`. Equalities already
  /// enforced within an atomic relation also participate in this closure.
  ///
  /// The closure is position-insensitive, so an edge applied under the
  /// null-padding side of an outer join is credited even though its equality
  /// does not hold on the padded rows.
  void checkEdgesEnforced(const folly::F14FastSet<size_t>& appliedEdges) const;

  /// True when the conjunct reads a column and is deterministic. The emitter
  /// applies a conjunct at the first join that covers the relations whose
  /// columns it reads, which gives the result of applying it where it was
  /// written only for such a conjunct.
  static bool canPlace(ExprCP conjunct);

  /// Appends a filter conjunct. `conjunct.expr` must satisfy canPlace(), and
  /// `conjunct.relations` must be a subset of the relations already in
  /// `relations()`.
  void addFilterConjunct(FilterConjunct conjunct);

  const std::vector<FilterConjunct>& filterConjuncts() const {
    return filterConjuncts_;
  }

  /// Appends an equality. `equality.relations` must be a subset of the
  /// relations already in `relations()`, and each side must read a column.
  void addEquality(Equality equality);

  /// Columns the cluster's plan must output (the cluster root's output
  /// columns). Used to decide which of a subplan's columns survive past it: a
  /// cover's output columns are its columns that are either targets or
  /// referenced by a not-yet-applied edge / filter.
  void setTargetColumns(PlanObjectSet targetColumns);

  const PlanObjectSet& targetColumns() const {
    return targetColumns_;
  }

  /// Appends a defined column. `column.relations` must be a subset of the
  /// relations already in `relations()`, and each column is defined once.
  void addDefinedColumn(DefinedColumn column);

  /// Defined columns in the order they were added.
  const std::vector<DefinedColumn>& definedColumns() const {
    return definedColumns_;
  }

  /// Returns the definition of `column`, or nullptr if the graph does not
  /// define it.
  const DefinedColumn* definition(ColumnCP column) const;

  /// The columns a subplan over `cover` can supply:
  /// - the output columns of every relation in `cover`;
  /// - each output of an edge within `cover` that differs from its source
  ///   column, such as the copy an outer join makes of a column it
  ///   null-extends;
  /// - the mark column of each semi-project edge within `cover`;
  /// - each defined column whose relations `cover` contains.
  PlanObjectSet coverColumns(const RelationSet& cover) const;

  /// Maps each column of `cover` to the representative of its equivalence group
  /// under the equalities that hold on every row of a subplan over `cover`:
  /// the keys of the edges within `cover` whose joins emit matched rows only
  /// (an outer join's null-padded key is not equal), and the graph's
  /// equalities whose relations `cover` contains. Columns equated to nothing
  /// map to themselves. The representative is the group's column that reaches
  /// a target by its own name if any — a target, or the source an outer join
  /// copies into one, so the copy needs no rename — else a column that is not a
  /// defined column, then the smallest name, then the smallest id; name rather
  /// than id because ids come from a process-global counter, which would make
  /// the choice non-reproducible across runs and query forms. The order is
  /// total, so `best(A∪B) = best(best A, best B)`: a join's representative is
  /// always one of its children's representatives, hence present in a child's
  /// output, independent of join order. Where a child emits one side only, the
  /// representative is made present by the projection the emitter places above
  /// it. Used to collapse provably-equal columns to one, consistently for
  /// costing (row width) and emission (output columns and key/filter
  /// references).
  folly::F14FastMap<ColumnCP, ColumnCP> coverColumnReps(
      const RelationSet& cover) const;

  /// The columns a subplan over `cover` must output: its `coverColumns` that
  /// are target columns, or that an edge or filter conjunct crossing the cover
  /// boundary reads. Conjuncts are placed at joins, so a single relation also
  /// outputs what a conjunct reading only it reads. A demanded defined column
  /// that `cover` cannot compute demands the columns its expression reads
  /// instead. This demand depends only on `cover`'s boundary, not on the
  /// internal join order, so it is the precise output set both for costing a
  /// candidate (row width) and for setting the emitted join's output columns.
  PlanObjectSet coverOutputColumns(const RelationSet& cover) const;

  const std::vector<Relation>& relations() const {
    return relations_;
  }

  /// Looks up a relation by id.
  const Relation& relation(int32_t id) const {
    return relations_[id];
  }

  const std::vector<JoinEdge>& edges() const {
    return edges_;
  }

  /// Classifies the edges covered by `left` and `right` that cross their
  /// boundary. Returns nullopt when an edge straddles the boundary and cannot
  /// be applied as an inner filter above the join.
  std::optional<CrossingEdges> crossingEdges(
      const RelationSet& left,
      const RelationSet& right) const;

  /// Maps each column an inner equi-join edge reads as a key to its class
  /// among those columns. Columns of one class hold equal values on every row
  /// the inner edges between them emit, given the equalities within a single
  /// relation between those columns.
  folly::F14FastMap<ColumnCP, ColumnCP> keyClasses() const;

  /// Returns `edgeIndices`, the inner equi-join edges crossing from `left` to
  /// `right`, in edge-index order after removing each edge whose key
  /// equalities are already implied by earlier edges and by the equalities
  /// that hold within each input: the keys of its edges whose joins emit
  /// matched rows only, and the graph's equalities whose relations it
  /// contains. The first edge is always kept.
  std::vector<size_t> canonicalKeyEdges(
      std::vector<size_t> edgeIndices,
      const RelationSet& left,
      const RelationSet& right) const;

  /// Returns the set of relations reachable from `seed` by repeatedly
  /// following edges whose eligibility sides are entirely within `bound`.
  RelationSet connectedComponent(RelationSet seed, RelationSet bound) const;

  /// Checks that all relations are connected to each other via
  /// edges. DPhyp's main enumeration loop requires a connected
  /// hypergraph.
  void checkConsistency() const;

 private:
  // Empties the cover-derived memo caches. Called by every builder mutation so
  // the caches never outlive the graph state they were computed from.
  void invalidateCoverCaches();

  // Indexed by relation id.
  std::vector<Relation> relations_;
  std::vector<JoinEdge> edges_;
  std::vector<WrittenJoin> writtenJoins_;
  std::vector<FilterConjunct> filterConjuncts_;
  std::vector<Equality> equalities_;
  std::vector<DefinedColumn> definedColumns_;
  // Index of each defined column in `definedColumns_`.
  folly::F14FastMap<ColumnCP, size_t> definitionIndex_;
  // Bitset of every relation id currently in the hypergraph.
  RelationSet relationIds_;
  // Bitset of relations registered via `addUnnestRelation`.
  RelationSet unnestRelationIds_;
  // Unnest relations an unnest edge expands; see `expandedRelationIds()`.
  RelationSet expandedRelationIds_;
  // Columns the cluster's plan must output. See setTargetColumns().
  PlanObjectSet targetColumns_;

  // Memoized coverOutputColumns() results, keyed by cover. coverOutputColumns
  // is a pure function of the frozen graph but the cost model queries it once
  // per join candidate during enumeration; caching collapses the per-candidate
  // recomputation (a union-find over all inner edges) that otherwise dominates
  // planning a many-relation same-key join. Invalidated by
  // invalidateCoverCaches(). Assumes single-threaded planning (the mutable
  // cache makes the const method non-thread-safe).
  mutable folly::F14FastMap<RelationSet, PlanObjectSet>
      coverOutputColumnsCache_;
};

} // namespace facebook::axiom::optimizer
